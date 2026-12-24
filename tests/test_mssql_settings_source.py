"""Connection settings come from the process environment or the ``.env`` file, per prefix (conductor Part A)."""
import sys
from unittest.mock import MagicMock

import pytest

# pyodbc needs native ODBC drivers that may be missing; the connection is never opened here.
sys.modules.setdefault('pyodbc', MagicMock())

import sql.connection.mssql as mssql_module  # noqa: E402
from helpers.enums import ServerToConnect, SQLAuthentication  # noqa: E402
from sql.connection.mssql import MSSQLConnection  # noqa: E402

O3, AURA = ServerToConnect.O3, ServerToConnect.Aura
_KEYS = ('DRIVER', 'SERVER', 'DATABASE', 'SCHEMA', 'AUTH', 'USERID', 'PASSWORD')


def _values(tag, **overrides):
    """Synthetic config values for one prefix; every value is distinct and carries a SYNTHETIC_ sentinel."""
    base = {
        'DRIVER': '{SYNTHETIC_DRIVER}', 'SERVER': f'SYNTHETIC_{tag}_HOST', 'DATABASE': f'SYNTHETIC_{tag}_DB',
        'SCHEMA': f'SYNTHETIC_{tag}_SCHEMA', 'AUTH': 'SQL', 'USERID': f'SYNTHETIC_{tag}_USER',
        'PASSWORD': f'SYNTHETIC_{tag}_PASSWORD',
    }
    base.update(overrides)
    return base


def _set_env(monkeypatch, prefix, tag, **overrides):
    for key, value in _values(tag, **overrides).items():
        monkeypatch.setenv(f'{prefix}{key}', value)


def _write_dotenv(folder, prefix, tag, **overrides):
    values = _values(tag, **overrides)
    (folder / '.env').write_text(''.join(f'{prefix}{k}={v}\n' for k, v in values.items()), encoding='utf-8')


@pytest.fixture(autouse=True)
def isolated_dotenv(tmp_path, monkeypatch):
    """Working directory is an empty tmp_path and the module-relative .env walk is pointed at it too.

    The real ``find_dotenv`` walks up from ``mssql.py``, so without this a developer's real ``.env`` could be read.
    """
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(mssql_module, 'find_dotenv', lambda *a, **k: '')
    return tmp_path


@pytest.fixture
def spy(monkeypatch):
    """Record every call to the module's .env readers."""
    calls = {'dotenv_values': [], 'find_dotenv': []}
    real_values, real_find = mssql_module.dotenv_values, mssql_module.find_dotenv

    def dotenv_values(*a, **k):
        calls['dotenv_values'].append((a, k))
        return real_values(*a, **k)

    def find_dotenv(*a, **k):
        calls['find_dotenv'].append((a, k))
        return real_find(*a, **k)

    monkeypatch.setattr(mssql_module, 'dotenv_values', dotenv_values)
    monkeypatch.setattr(mssql_module, 'find_dotenv', find_dotenv)
    return calls


def _flat_exception_texts(exc):
    """str() of the exception and of everything chained to it through __cause__ or __context__."""
    seen, texts, stack = set(), [], [exc]
    while stack:
        e = stack.pop()
        if e is None or id(e) in seen:
            continue
        seen.add(id(e))
        texts.append(str(e))
        stack += [e.__cause__, e.__context__]
    return texts


def _config_error(server):
    with pytest.raises(mssql_module.ConfigError) as info:
        MSSQLConnection.create_connection(server)
    return info.value


class TestConfigErrorType:
    def test_is_a_value_error(self):
        assert issubclass(mssql_module.ConfigError, ValueError)

    def test_constants(self):
        assert mssql_module.SOURCE_ENVIRONMENT == 'environment'
        assert mssql_module.SOURCE_DOTENV == '.env'


class TestEnvironmentSource:
    def test_a1_both_prefixes_from_environment(self, monkeypatch):
        _set_env(monkeypatch, 'O3_', 'O3')
        _set_env(monkeypatch, 'AURA_', 'AURA')
        o3 = MSSQLConnection.create_connection(O3)
        aura = MSSQLConnection.create_connection(AURA)
        assert (o3.host, o3.database, o3.schema) == ('SYNTHETIC_O3_HOST', 'SYNTHETIC_O3_DB', 'SYNTHETIC_O3_SCHEMA')
        assert (aura.host, aura.database) == ('SYNTHETIC_AURA_HOST', 'SYNTHETIC_AURA_DB')
        assert o3.settings_source == aura.settings_source == mssql_module.SOURCE_ENVIRONMENT
        assert o3.authentication == SQLAuthentication.SQL

    def test_a9_environment_only_never_reads_dotenv(self, monkeypatch, spy):
        _set_env(monkeypatch, 'O3_', 'O3')
        _set_env(monkeypatch, 'AURA_', 'AURA')
        MSSQLConnection.create_connection(O3)
        MSSQLConnection.create_connection(AURA)
        assert spy == {'dotenv_values': [], 'find_dotenv': []}

    def test_a7_prefix_stripped_by_length(self, monkeypatch):
        _set_env(monkeypatch, 'O3_', 'O3', TRUSTSERVERCERTIFICATE='yes', ENCRYPT='optional')
        with pytest.warns(UserWarning):
            conn = MSSQLConnection.create_connection(O3)
        assert (conn.trust_server_cert, conn.encrypt) == ('yes', 'optional')

    def test_values_are_literal(self, monkeypatch):
        _set_env(monkeypatch, 'O3_', 'O3', PASSWORD='"SYNTHETIC_PW" # ${HOME}', SERVER='  ')
        conn = MSSQLConnection.create_connection(O3)
        assert conn._MSSQLConnection__password == '"SYNTHETIC_PW" # ${HOME}'
        assert conn.host == '  '

    def test_a16_empty_optional_keys_are_unset(self, monkeypatch):
        _set_env(monkeypatch, 'O3_', 'O3', ENCRYPT='', TRUSTSERVERCERTIFICATE='')
        conn = MSSQLConnection.create_connection(O3)
        assert (conn.encrypt, conn.trust_server_cert) == ('yes', 'no')

    def test_a15_integrated_with_userid_and_password_values_ignored(self, monkeypatch):
        _set_env(monkeypatch, 'O3_', 'O3', AUTH='INTEGRATED')
        conn = MSSQLConnection.create_connection(O3)
        assert conn.authentication == SQLAuthentication.Integrated
        parts = conn._MSSQLConnection__connection_string()
        assert parts['Trusted_Connection'] == 'yes' and 'UID' not in parts and 'PWD' not in parts

    @pytest.mark.parametrize('shape', ['absent', 'empty'])
    @pytest.mark.parametrize('keys', [('USERID',), ('PASSWORD',), ('USERID', 'PASSWORD')])
    def test_a15_integrated_userid_password_absent_or_empty_in_environment(self, monkeypatch, shape, keys):
        _set_env(monkeypatch, 'O3_', 'O3', AUTH='integrated')
        for key in keys:
            if shape == 'absent':
                monkeypatch.delenv(f'O3_{key}')
            else:
                monkeypatch.setenv(f'O3_{key}', '')
        conn = MSSQLConnection.create_connection(O3)
        parts = conn._MSSQLConnection__connection_string()
        assert conn.settings_source == 'environment'
        assert parts['Trusted_Connection'] == 'yes' and 'UID' not in parts and 'PWD' not in parts

    @pytest.mark.parametrize('lines', [
        '',                                    # absent
        'O3_USERID\nO3_PASSWORD\n',            # bare keys: python-dotenv gives None
        'O3_USERID=\nO3_PASSWORD=\n',          # empty strings
    ])
    def test_a15_integrated_userid_password_absent_none_or_empty_in_dotenv(self, isolated_dotenv, lines):
        values = {k: v for k, v in _values('O3', AUTH='INTEGRATED').items() if k not in ('USERID', 'PASSWORD')}
        (isolated_dotenv / '.env').write_text(''.join(f'O3_{k}={v}\n' for k, v in values.items()) + lines,
                                              encoding='utf-8')
        conn = MSSQLConnection.create_connection(O3)
        parts = conn._MSSQLConnection__connection_string()
        assert conn.settings_source == '.env'
        assert parts['Trusted_Connection'] == 'yes' and 'UID' not in parts and 'PWD' not in parts

    @pytest.mark.parametrize('key', ['DRIVER', 'SERVER', 'DATABASE', 'SCHEMA', 'AUTH'])
    def test_a15_other_keys_still_required_under_integrated(self, monkeypatch, key):
        _set_env(monkeypatch, 'O3_', 'O3', **{'AUTH': 'INTEGRATED', key: ''})
        err = _config_error(O3)
        assert key in str(err) and 'the environment' in str(err)

    @pytest.mark.parametrize('key', ['USERID', 'PASSWORD'])
    @pytest.mark.parametrize('shape', ['absent', 'empty'])
    def test_a15_sql_auth_still_requires_userid_and_password_in_environment(self, monkeypatch, key, shape):
        _set_env(monkeypatch, 'O3_', 'O3', AUTH='SQL')
        if shape == 'absent':
            monkeypatch.delenv(f'O3_{key}')
        else:
            monkeypatch.setenv(f'O3_{key}', '')
        err = _config_error(O3)
        assert key in str(err) and 'the environment' in str(err)
        assert not any('SYNTHETIC_' in t for t in _flat_exception_texts(err))

    @pytest.mark.parametrize('key', ['USERID', 'PASSWORD'])
    def test_a15_sql_auth_bare_dotenv_key_raises(self, isolated_dotenv, key):
        values = {k: v for k, v in _values('O3', AUTH='SQL').items() if k != key}
        (isolated_dotenv / '.env').write_text(''.join(f'O3_{k}={v}\n' for k, v in values.items()) + f'O3_{key}\n',
                                              encoding='utf-8')
        err = _config_error(O3)
        assert key in str(err) and 'the .env file' in str(err)

    def test_required_keys_text_marks_sql_only_keys(self):
        text = str(_config_error(O3))
        assert 'Required keys are: DRIVER, SERVER, DATABASE, SCHEMA, AUTH, USERID, PASSWORD' in text
        assert 'only when AUTH is SQL' in text

    @pytest.mark.parametrize('key', _KEYS)
    def test_a6_empty_required_key_raises_naming_key_and_source(self, monkeypatch, key):
        _set_env(monkeypatch, 'O3_', 'O3', **{key: ''})
        err = _config_error(O3)
        assert isinstance(err, ValueError)
        assert key in str(err) and 'the environment' in str(err)
        assert not any('SYNTHETIC_' in t for t in _flat_exception_texts(err))

    def test_a6_all_empty_keys_are_named(self, monkeypatch):
        _set_env(monkeypatch, 'O3_', 'O3', USERID='', PASSWORD='')
        assert 'USERID, PASSWORD' in str(_config_error(O3))

    def test_whitespace_value_is_a_literal_value_not_empty(self, monkeypatch):
        _set_env(monkeypatch, 'O3_', 'O3', PASSWORD=' ')
        assert MSSQLConnection.create_connection(O3).settings_source == 'environment'


class TestDotenvSource:
    def test_a2_dotenv_when_no_prefix_in_environment(self, isolated_dotenv, spy):
        _write_dotenv(isolated_dotenv, 'O3_', 'O3', TRUSTSERVERCERTIFICATE='no')
        conn = MSSQLConnection.create_connection(O3)
        assert (conn.host, conn.database, conn.schema) == ('SYNTHETIC_O3_HOST', 'SYNTHETIC_O3_DB', 'SYNTHETIC_O3_SCHEMA')
        assert conn.settings_source == mssql_module.SOURCE_DOTENV
        assert all(k.get('interpolate') is False for _, k in spy['dotenv_values'])
        assert spy['find_dotenv'] == []  # the cwd .env wins; the module-relative walk is not consulted

    def test_a2_falls_back_to_find_dotenv_when_cwd_has_none(self, tmp_path, monkeypatch):
        elsewhere = tmp_path / 'elsewhere'
        elsewhere.mkdir()
        _write_dotenv(elsewhere, 'AURA_', 'AURA')
        monkeypatch.setattr(mssql_module, 'find_dotenv', lambda *a, **k: str(elsewhere / '.env'))
        assert MSSQLConnection.create_connection(AURA).host == 'SYNTHETIC_AURA_HOST'

    def test_dotenv_interpolation_stays_off(self, isolated_dotenv):
        _write_dotenv(isolated_dotenv, 'O3_', 'O3', PASSWORD='SYNTHETIC_${PW}')
        assert MSSQLConnection.create_connection(O3)._MSSQLConnection__password == 'SYNTHETIC_${PW}'

    def test_a3_environment_prefix_never_mixes_with_dotenv(self, monkeypatch, isolated_dotenv, spy):
        _write_dotenv(isolated_dotenv, 'O3_', 'O3', SERVER='SYNTHETIC_DOTENV_HOST', ENCRYPT='optional')
        _set_env(monkeypatch, 'O3_', 'O3')
        conn = MSSQLConnection.create_connection(O3)
        assert conn.host == 'SYNTHETIC_O3_HOST'
        assert conn.encrypt == 'yes'  # O3_ENCRYPT exists only in .env, so it is not used
        assert spy['dotenv_values'] == []

    def test_a3_partial_environment_prefix_does_not_borrow_dotenv_keys(self, monkeypatch, isolated_dotenv):
        _write_dotenv(isolated_dotenv, 'O3_', 'O3')
        monkeypatch.setenv('O3_SERVER', 'SYNTHETIC_ENV_HOST')
        err = _config_error(O3)
        assert "Missing required config key 'DRIVER'" in str(err) and 'the environment' in str(err)

    def test_a4_each_prefix_uses_its_own_source(self, monkeypatch, isolated_dotenv):
        _set_env(monkeypatch, 'O3_', 'O3')
        _write_dotenv(isolated_dotenv, 'AURA_', 'AURA')
        o3 = MSSQLConnection.create_connection(O3)
        aura = MSSQLConnection.create_connection(AURA)
        assert (o3.host, o3.settings_source) == ('SYNTHETIC_O3_HOST', 'environment')
        assert (aura.host, aura.settings_source) == ('SYNTHETIC_AURA_HOST', '.env')

    @pytest.mark.parametrize('name', ['SYNTHETIC_O3_SERVER', 'MYAURA_DATABASE', 'PRODO3_SERVER', 'O3SERVER'])
    def test_a5_lookalike_environment_variables_are_ignored(self, monkeypatch, isolated_dotenv, name):
        monkeypatch.setenv(name, 'SYNTHETIC_IGNORED')
        _write_dotenv(isolated_dotenv, 'O3_', 'O3')
        conn = MSSQLConnection.create_connection(O3)
        assert conn.settings_source == '.env' and conn.host == 'SYNTHETIC_O3_HOST'

    def test_a5_lookalike_dotenv_keys_are_ignored(self, isolated_dotenv):
        _write_dotenv(isolated_dotenv, 'O3_', 'O3')
        with (isolated_dotenv / '.env').open('a', encoding='utf-8') as fh:
            fh.write('PRODO3_SERVER=SYNTHETIC_IGNORED\nO3_SERVER_OLD=SYNTHETIC_IGNORED\nMYAURA_DATABASE=SYNTHETIC_IGNORED\n')
        conn = MSSQLConnection.create_connection(O3)
        assert conn.host == 'SYNTHETIC_O3_HOST' and conn.database == 'SYNTHETIC_O3_DB'

    def test_a5_lookalike_dotenv_keys_alone_give_missing_key_error(self, isolated_dotenv):
        (isolated_dotenv / '.env').write_text('PRODO3_SERVER=SYNTHETIC_X\n', encoding='utf-8')
        err = _config_error(O3)
        assert "Missing required config key 'DRIVER'" in str(err)

    def test_missing_key_message_without_any_source(self):
        err = _config_error(O3)
        text = str(err)
        assert "Missing required config key 'DRIVER'" in text
        assert 'Required keys are: DRIVER, SERVER, DATABASE, SCHEMA, AUTH, USERID, PASSWORD' in text
        assert 'O3_* or AURA_*' in text and 'the .env file' in text

    def test_missing_key_in_environment_names_the_environment(self, monkeypatch):
        _set_env(monkeypatch, 'O3_', 'O3')
        monkeypatch.delenv('O3_SCHEMA')
        text = str(_config_error(O3))
        assert "Missing required config key 'SCHEMA'" in text and 'O3_* or AURA_*' in text
        assert 'the environment' in text

    def test_bare_dotenv_key_raises_naming_key_and_file(self, isolated_dotenv):
        (isolated_dotenv / '.env').write_text(
            ''.join(f'O3_{k}={v}\n' for k, v in _values('O3').items() if k != 'PASSWORD') + 'O3_PASSWORD\n',
            encoding='utf-8')
        err = _config_error(O3)
        assert 'PASSWORD' in str(err) and 'the .env file' in str(err)

    def test_empty_dotenv_values_are_unchanged(self, isolated_dotenv):
        _write_dotenv(isolated_dotenv, 'O3_', 'O3', PASSWORD='', ENCRYPT='')
        with pytest.warns(UserWarning):  # Encrypt is not 'yes': the empty value still reaches the config
            conn = MSSQLConnection.create_connection(O3)
        assert conn._MSSQLConnection__password == '' and conn.encrypt == ''


class TestSettingsSourceAttribute:
    def test_direct_construction_defaults_to_dotenv(self):
        assert MSSQLConnection(_values('O3')).settings_source == '.env'

    def test_direct_construction_with_empty_password_still_works(self):
        MSSQLConnection(_values('O3', PASSWORD=''))


class TestAuthErrors:
    @pytest.mark.parametrize('source', ['environment', '.env', 'direct'])
    def test_a8_invalid_auth_is_a_config_error_without_the_value(self, monkeypatch, isolated_dotenv, source):
        values = _values('O3', AUTH='SYNTHETIC_BADAUTH')
        if source == 'environment':
            _set_env(monkeypatch, 'O3_', 'O3', AUTH='SYNTHETIC_BADAUTH')
            call = lambda: MSSQLConnection.create_connection(O3)  # noqa: E731
        elif source == '.env':
            _write_dotenv(isolated_dotenv, 'O3_', 'O3', AUTH='SYNTHETIC_BADAUTH')
            call = lambda: MSSQLConnection.create_connection(O3)  # noqa: E731
        else:
            call = lambda: MSSQLConnection(values)  # noqa: E731
        with pytest.raises(mssql_module.ConfigError) as info:
            call()
        text = str(info.value)
        assert 'AUTH' in text and 'SQL' in text and 'INTEGRATED' in text
        assert ('the environment' if source == 'environment' else 'the .env file') in text
        for chained in _flat_exception_texts(info.value):
            assert 'SYNTHETIC_' not in chained

    @pytest.mark.parametrize('auth', ['sql', 'Integrated', 'integrated'])
    def test_auth_is_case_insensitive_as_before(self, auth):
        MSSQLConnection(_values('O3', AUTH=auth))

    def test_a8_missing_key_error_chains_no_value(self):
        config = _values('O3')
        del config['DRIVER']
        with pytest.raises(mssql_module.ConfigError) as info:
            MSSQLConnection(config)
        assert not any('SYNTHETIC_' in t for t in _flat_exception_texts(info.value))

    def test_a8_none_value_error_is_a_config_error(self):
        with pytest.raises(mssql_module.ConfigError, match='PASSWORD'):
            MSSQLConnection(_values('O3', PASSWORD=None))

    def test_unsupported_server_is_a_config_error(self):
        with pytest.raises(mssql_module.ConfigError, match='Provided server not supported'):
            MSSQLConnection.create_connection('SYNTHETIC_NOT_A_SERVER')


class TestSettingsSwitch:
    def test_a13_switch_with_both_prefixes_equals_a1(self, monkeypatch, spy):
        monkeypatch.setenv('PY_O3_SETTINGS', 'environment')
        _set_env(monkeypatch, 'O3_', 'O3')
        _set_env(monkeypatch, 'AURA_', 'AURA')
        o3 = MSSQLConnection.create_connection(O3)
        aura = MSSQLConnection.create_connection(AURA)
        assert (o3.host, aura.host) == ('SYNTHETIC_O3_HOST', 'SYNTHETIC_AURA_HOST')
        assert o3.settings_source == aura.settings_source == 'environment'
        assert spy == {'dotenv_values': [], 'find_dotenv': []}

    @pytest.mark.parametrize('server,prefix', [(O3, 'O3_'), (AURA, 'AURA_')])
    def test_a13_absent_prefix_raises_naming_it_even_with_dotenv(self, monkeypatch, isolated_dotenv, spy, server, prefix):
        monkeypatch.setenv('PY_O3_SETTINGS', 'environment')
        _write_dotenv(isolated_dotenv, prefix, 'DOTENV')
        err = _config_error(server)
        assert f'{prefix}*' in str(err) and 'PY_O3_SETTINGS' in str(err)
        other = 'AURA_*' if prefix == 'O3_' else 'O3_*'
        assert other not in str(err)
        assert spy == {'dotenv_values': [], 'find_dotenv': []}

    def test_a13_dry_run_with_only_aura_succeeds(self, monkeypatch):
        monkeypatch.setenv('PY_O3_SETTINGS', 'environment')
        _set_env(monkeypatch, 'AURA_', 'AURA')
        assert MSSQLConnection.create_connection(AURA).host == 'SYNTHETIC_AURA_HOST'
        assert 'O3_*' in str(_config_error(O3))

    @pytest.mark.parametrize('value', ['', 'Environment', 'ENVIRONMENT', 'env', ' environment', 'environment ',
                                       'SYNTHETIC_SWITCH_VALUE', 'dotenv', '.env'])
    def test_a13_any_other_value_raises_a_fixed_message(self, monkeypatch, value):
        monkeypatch.setenv('PY_O3_SETTINGS', value)
        _set_env(monkeypatch, 'O3_', 'O3')
        err = _config_error(O3)
        text = str(err)
        assert 'PY_O3_SETTINGS' in text and "'environment'" in text
        if value:
            assert f"'{value}'" not in text and 'SYNTHETIC_SWITCH_VALUE' not in text
        assert not any('SYNTHETIC_' in t for t in _flat_exception_texts(err))

    def test_a13_switch_read_on_every_call(self, monkeypatch, isolated_dotenv):
        _write_dotenv(isolated_dotenv, 'O3_', 'O3')
        assert MSSQLConnection.create_connection(O3).settings_source == '.env'
        monkeypatch.setenv('PY_O3_SETTINGS', 'environment')
        _config_error(O3)
        monkeypatch.delenv('PY_O3_SETTINGS')
        assert MSSQLConnection.create_connection(O3).settings_source == '.env'

    def test_a13_unset_switch_uses_per_prefix_rule(self, monkeypatch, isolated_dotenv):
        _write_dotenv(isolated_dotenv, 'AURA_', 'AURA')
        _set_env(monkeypatch, 'O3_', 'O3')
        assert MSSQLConnection.create_connection(AURA).settings_source == '.env'
        assert MSSQLConnection.create_connection(O3).settings_source == 'environment'


@pytest.mark.parametrize('prefix,server', [('AURA_', AURA), ('O3_', O3)])
@pytest.mark.parametrize('source', ['environment', '.env'])
@pytest.mark.parametrize('credentials', ['missing', 'empty'])
@pytest.mark.parametrize('auth', ['INTEGRATED ', 'SYNTHETIC_INVALID', 'sQl', 'iNtEgRaTeD'])
def test_auth_before_credentials(monkeypatch, isolated_dotenv, prefix, server, source, credentials, auth):
    values = _values('TEST', AUTH=auth)
    for key in ('USERID', 'PASSWORD'):
        if credentials == 'missing':
            del values[key]
        else:
            values[key] = ''
    if source == 'environment':
        for key, value in values.items():
            monkeypatch.setenv(prefix + key, value)
        where = 'the environment'
    else:
        # Quote the trailing space and use bare keys for missing values in the file.
        lines = [f'{prefix}{k}="{v}"\n' if v else f'{prefix}{k}\n' for k, v in values.items()]
        (isolated_dotenv / '.env').write_text(''.join(lines), encoding='utf-8')
        where = 'the .env file'

    if auth == 'iNtEgRaTeD':
        assert MSSQLConnection.create_connection(server).authentication == SQLAuthentication.Integrated
        return
    exc = _config_error(server)
    assert 'SYNTHETIC_' not in ''.join(_flat_exception_texts(exc))
    if auth == 'sQl':
        primary = "Missing required config key 'USERID'" if credentials == 'missing' else 'Config key(s) USERID, PASSWORD'
        assert str(exc).startswith(primary)
        assert where in str(exc)
    else:
        assert str(exc) == f'Config key AUTH must be one of SQL, INTEGRATED (in {where}).'
