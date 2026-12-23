import sys
import warnings
from unittest.mock import MagicMock

import pytest

# Mock pyodbc before importing MSSQLConnection, since pyodbc requires
# native ODBC drivers that may not be available in all environments.
sys.modules.setdefault('pyodbc', MagicMock())

import sql.connection.mssql as mssql_module  # noqa: E402
from helpers.enums import ServerToConnect  # noqa: E402
from sql.connection.mssql import MSSQLConnection, odbc_connection_string, quote_odbc_value  # noqa: E402


def _make_config(**overrides) -> dict[str, str]:
    """Create a valid config dictionary with optional overrides."""
    base = {
        'DRIVER': '{ODBC Driver 17 for SQL Server}',
        'SERVER': 'localhost',
        'DATABASE': 'TestDB',
        'SCHEMA': 'dbo',
        'AUTH': 'SQL',
        'USERID': 'sa',
        'PASSWORD': 'secret',
    }
    base.update(overrides)
    return base


class TestMissingKeyRaisesValueError:
    """Tests that missing required keys raise ValueError with a helpful message."""

    @pytest.mark.parametrize("missing_key", [
        'DRIVER', 'SERVER', 'DATABASE', 'SCHEMA', 'AUTH', 'USERID', 'PASSWORD',
    ])
    def test_missing_required_key_raises_value_error(self, missing_key):
        config = _make_config()
        del config[missing_key]
        with pytest.raises(ValueError, match=f"Missing required config key '{missing_key}'"):
            MSSQLConnection(config)

    def test_error_message_lists_all_required_keys(self):
        config = _make_config()
        del config['DRIVER']
        with pytest.raises(ValueError, match="Required keys are:.*DRIVER.*SERVER.*DATABASE"):
            MSSQLConnection(config)

    def test_error_message_mentions_prefix_format(self):
        config = _make_config()
        del config['DRIVER']
        with pytest.raises(ValueError, match=r"O3_\* or AURA_\*"):
            MSSQLConnection(config)


class TestNoneValueRaisesValueError:
    """#83: a bare key line (python-dotenv gives None) names the key. Owner Q8: under Integrated auth USERID and
    PASSWORD are not required, so None there is accepted; every other key still raises under either auth mode."""

    @pytest.mark.parametrize("key", ['DRIVER', 'SERVER', 'DATABASE', 'SCHEMA', 'AUTH', 'USERID', 'PASSWORD'])
    def test_none_value_names_the_key(self, key):
        config = _make_config(AUTH="SQL", PASSWORD='FAKE_PASSWORD', USERID='FAKE_USER')
        config[key] = None
        with pytest.raises(ValueError, match=key) as ei:
            MSSQLConnection(config)
        assert "FAKE_PASSWORD" not in str(ei.value)
        assert "FAKE_USER" not in str(ei.value)

    @pytest.mark.parametrize("key", ['DRIVER', 'SERVER', 'DATABASE', 'SCHEMA', 'AUTH'])
    def test_none_value_names_the_key_under_integrated(self, key):
        config = _make_config(AUTH="Integrated", PASSWORD='FAKE_PASSWORD', USERID='FAKE_USER')
        config[key] = None
        with pytest.raises(ValueError, match=key) as ei:
            MSSQLConnection(config)
        assert "FAKE_PASSWORD" not in str(ei.value)
        assert "FAKE_USER" not in str(ei.value)

    @pytest.mark.parametrize("key", ['USERID', 'PASSWORD'])
    def test_none_userid_or_password_is_accepted_under_integrated(self, key):
        config = _make_config(AUTH="Integrated", PASSWORD='FAKE_PASSWORD', USERID='FAKE_USER')
        config[key] = None
        conn = MSSQLConnection(config)
        parts = conn._MSSQLConnection__connection_string()
        assert parts['Trusted_Connection'] == 'yes'
        assert 'UID' not in parts and 'PWD' not in parts

    def test_all_none_keys_are_named(self):
        with pytest.raises(ValueError, match="USERID, PASSWORD"):
            MSSQLConnection(_make_config(**{k: None for k in ("USERID", "PASSWORD")}))


class TestTLSWarningEncrypt:
    """Tests for TLS warnings when Encrypt is not 'yes'."""

    def test_warns_when_encrypt_is_no(self):
        config = _make_config(ENCRYPT='no')
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            MSSQLConnection(config)
            encrypt_warnings = [x for x in w if "Encrypt" in str(x.message)]
            assert len(encrypt_warnings) == 1

    def test_warns_when_encrypt_is_optional(self):
        config = _make_config(ENCRYPT='optional')
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            MSSQLConnection(config)
            encrypt_warnings = [x for x in w if "Encrypt" in str(x.message)]
            assert len(encrypt_warnings) == 1


class TestTLSWarningTrustServerCertificate:
    """Tests for TLS warnings when TrustServerCertificate is 'yes'."""

    def test_warns_when_trust_server_certificate_is_yes(self):
        config = _make_config(TRUSTSERVERCERTIFICATE='yes')
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            MSSQLConnection(config)
            trust_warnings = [x for x in w if "TrustServerCertificate" in str(x.message)]
            assert len(trust_warnings) == 1


class TestNoWarningWithSecureDefaults:
    """Tests that no warnings are raised when secure defaults are used."""

    def test_no_warnings_with_explicit_secure_values(self):
        config = _make_config(ENCRYPT='yes', TRUSTSERVERCERTIFICATE='no')
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            MSSQLConnection(config)
            tls_warnings = [
                x for x in w
                if "Encrypt" in str(x.message) or "TrustServerCertificate" in str(x.message)
            ]
            assert len(tls_warnings) == 0

    def test_no_warnings_with_defaults(self):
        config = _make_config()
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            MSSQLConnection(config)
            tls_warnings = [
                x for x in w
                if "Encrypt" in str(x.message) or "TrustServerCertificate" in str(x.message)
            ]
            assert len(tls_warnings) == 0


class TestDefaultEncrypt:
    """Tests that Encrypt defaults to 'yes' when not in config."""

    def test_default_encrypt_is_yes(self):
        config = _make_config()
        # No ENCRYPT key in config
        conn = MSSQLConnection(config)
        assert conn.encrypt == 'yes'

    def test_explicit_encrypt_overrides_default(self):
        config = _make_config(ENCRYPT='no')
        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            conn = MSSQLConnection(config)
        assert conn.encrypt == 'no'


class TestDefaultTrustServerCertificate:
    """Tests that TrustServerCertificate defaults to 'no' when not in config."""

    def test_default_trust_server_certificate_is_no(self):
        config = _make_config()
        # No TRUSTSERVERCERTIFICATE key in config
        conn = MSSQLConnection(config)
        assert conn.trust_server_cert == 'no'

    def test_explicit_trust_server_certificate_overrides_default(self):
        config = _make_config(TRUSTSERVERCERTIFICATE='yes')
        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            conn = MSSQLConnection(config)
        assert conn.trust_server_cert == 'yes'


class TestConnectionStringAssembly:
    """Tests for connection string assembly for SQL and Integrated auth."""

    def test_sql_auth_connection_includes_uid_pwd(self):
        config = _make_config(AUTH='SQL')
        conn = MSSQLConnection(config)
        # Access the private connection_string method via name mangling
        conn_dict = conn._MSSQLConnection__connection_string()
        assert conn_dict['Trusted_Connection'] == 'no'
        assert conn_dict['UID'] == 'sa'
        assert conn_dict['PWD'] == 'secret'

    def test_integrated_auth_connection_uses_trusted(self):
        config = _make_config(AUTH='INTEGRATED')
        conn = MSSQLConnection(config)
        conn_dict = conn._MSSQLConnection__connection_string()
        assert conn_dict['Trusted_Connection'] == 'yes'
        assert 'UID' not in conn_dict
        assert 'PWD' not in conn_dict

    def test_sql_auth_includes_driver_server_database(self):
        config = _make_config()
        conn = MSSQLConnection(config)
        conn_dict = conn._MSSQLConnection__connection_string()
        assert conn_dict['Driver'] == '{ODBC Driver 17 for SQL Server}'
        assert conn_dict['Server'] == 'localhost'
        assert conn_dict['Database'] == 'TestDB'

    def test_sql_auth_includes_encrypt_and_trust(self):
        config = _make_config()
        conn = MSSQLConnection(config)
        conn_dict = conn._MSSQLConnection__connection_string()
        assert conn_dict['Encrypt'] == 'yes'
        assert conn_dict['TrustServerCertificate'] == 'no'

    def test_invalid_auth_raises_value_error(self):
        config = _make_config(AUTH='SQL')
        conn = MSSQLConnection(config)
        # Manually set to invalid auth to trigger the else branch
        conn.authentication = 'INVALID'
        with pytest.raises(ValueError, match="Provided server not supported"):
            conn._MSSQLConnection__connection_string()


def _parse_odbc(conn_str):
    """Reference ODBC parser: pairs split on ';'; a value starting with '{' runs to the matching '}', with '}}'
    read as a literal '}'. The first occurrence of a keyword wins, as in the driver."""
    attrs, i, n = {}, 0, len(conn_str)
    while i < n:
        eq = conn_str.index('=', i)
        key, i = conn_str[i:eq].strip().upper(), eq + 1
        if i < n and conn_str[i] == '{':
            i, buf = i + 1, []
            while True:
                if conn_str[i] == '}':
                    if conn_str[i + 1:i + 2] == '}':
                        buf.append('}')
                        i += 2
                        continue
                    i += 1
                    break
                buf.append(conn_str[i])
                i += 1
            value = ''.join(buf)
            assert i == n or conn_str[i] == ';', f"junk after braced value at {i}"
        else:
            end = conn_str.find(';', i)
            end = n if end == -1 else end
            value, i = conn_str[i:end], end
        attrs.setdefault(key, value)
        i += 1
    return attrs


def _connect_string(monkeypatch, **overrides):
    """The string MSSQLConnection.connection() hands to pyodbc.connect, with pyodbc patched out."""
    fake = MagicMock()
    monkeypatch.setattr(mssql_module, 'pyodbc', fake)
    MSSQLConnection(_make_config(**overrides)).connection()
    return fake.connect.call_args.args[0]


class TestConnectionStringEscaping:
    """#51: config values reach the driver literally and cannot add or override keywords."""

    @pytest.mark.parametrize('password', [
        'FAKE;Encrypt=no;TrustServerCertificate=yes', 'FAKE}pw', '{FAKE}', 'FAKE{pw', ' FAKE pw ', 'FAKE=pw',
        'FAKE}};x', '',
    ])
    def test_password_round_trips_and_injects_nothing(self, monkeypatch, password):
        attrs = _parse_odbc(_connect_string(monkeypatch, **{'PASSWORD': password}))
        assert attrs['PWD'] == password
        assert attrs['ENCRYPT'] == 'yes'
        assert attrs['TRUSTSERVERCERTIFICATE'] == 'no'

    @pytest.mark.parametrize('field,key', [('SERVER', 'SERVER'), ('DATABASE', 'DATABASE'), ('USERID', 'UID')])
    def test_other_user_values_round_trip(self, monkeypatch, field, key):
        value = 'SYNTHETIC;UID=evil;PWD=x}'
        attrs = _parse_odbc(_connect_string(monkeypatch, **{field: value}))
        assert attrs[key] == value
        assert attrs['UID'] == (value if key == 'UID' else 'sa')
        assert attrs['PWD'] == 'secret'

    def test_integrated_auth_server_escaped(self, monkeypatch):
        attrs = _parse_odbc(_connect_string(monkeypatch, AUTH='INTEGRATED', SERVER='host;Trusted_Connection=no'))
        assert attrs['SERVER'] == 'host;Trusted_Connection=no'
        assert attrs['TRUSTED_CONNECTION'] == 'yes'

    @pytest.mark.parametrize('driver', ['{ODBC Driver 18 for SQL Server}', 'ODBC Driver 18 for SQL Server'])
    def test_driver_braced_once_whether_or_not_config_braces_it(self, monkeypatch, driver):
        assert _connect_string(monkeypatch, DRIVER=driver).startswith('Driver={ODBC Driver 18 for SQL Server};')

    @pytest.mark.parametrize('driver', [' {ODBC Driver 18 for SQL Server} ', '\tODBC Driver 18 for SQL Server '])
    def test_driver_whitespace_braced_once(self, monkeypatch, driver):
        """#84: surrounding whitespace is stripped from DRIVER before bracing."""
        assert _connect_string(monkeypatch, DRIVER=driver).startswith('Driver={ODBC Driver 18 for SQL Server};')

    def test_plain_values_unchanged(self, monkeypatch):
        assert _connect_string(monkeypatch) == (
            'Driver={ODBC Driver 17 for SQL Server};Server=localhost;Database=TestDB;Trusted_Connection=no;'
            'UID=sa;PWD=' + _make_config()['PASSWORD'] + ';Encrypt=yes;TrustServerCertificate=no')


class TestOdbcQuoting:
    """The module helpers that the connection class and the migration container test share."""

    @pytest.mark.parametrize('value,expected', [
        ('plain', 'plain'), ('a;b', '{a;b}'), ('a}b', '{a}}b}'), ('{a}', '{{a}}}'), (' a', '{ a}'), ('a ', '{a }'),
    ])
    def test_quote_odbc_value(self, value, expected):
        assert quote_odbc_value(value) == expected

    def test_odbc_connection_string_round_trips(self):
        attrs = {'Driver': '{FAKE Driver}', 'Server': 'h;x', 'PWD': 'FAKE}};{'}
        assert _parse_odbc(odbc_connection_string(attrs)) == {
            'DRIVER': 'FAKE Driver', 'SERVER': 'h;x', 'PWD': 'FAKE}};{'}

    def test_driver_whitespace_braced_once(self):
        """#84: the module helper strips DRIVER whitespace before bracing."""
        assert odbc_connection_string({"Driver": " {ODBC Driver 18 for SQL Server} "}) == \
            "Driver={ODBC Driver 18 for SQL Server}"


class TestCreateConnectionReadsEnvLiterally:
    """#84: .env values are read with interpolation off, so ``${VAR}`` is kept as written."""

    @pytest.mark.parametrize("server,prefix", [(ServerToConnect.O3, "O3"), (ServerToConnect.Aura, "AURA")])
    def test_create_connection_reads_env_without_interpolation(self, monkeypatch, server, prefix):
        seen = {}
        cfg = _make_config(PASSWORD="FAKE_PA${SS}")

        def fake_dotenv_values(*args, **kwargs):
            seen.update(kwargs)
            return {f"{prefix}_{k}": v for k, v in cfg.items()}

        monkeypatch.setattr(mssql_module, "dotenv_values", fake_dotenv_values)
        MSSQLConnection.create_connection(server)
        assert seen.get("interpolate") is False


class TestDotenvFromWorkingDirectory:
    """An installed ``py-o3`` reads ``.env`` from the operator's working directory, not site-packages (#7)."""

    @pytest.mark.parametrize('server,prefix', [('O3', 'O3'), ('Aura', 'AURA')])
    def test_reads_env_file_in_cwd(self, tmp_path, monkeypatch, server, prefix):
        from helpers.enums import ServerToConnect

        values = _make_config(SERVER='SYNTHETIC_HOST', DATABASE='SYNTHETIC_DB', PASSWORD='FAKE_PASSWORD')
        (tmp_path / '.env').write_text(''.join(f'{prefix}_{k}={v}\n' for k, v in values.items()), encoding='utf-8')
        monkeypatch.chdir(tmp_path)
        conn = MSSQLConnection.create_connection(getattr(ServerToConnect, server))
        # Compare to a bool so a failure never prints whatever another .env supplied.
        read_from_cwd = (conn.host, conn.database) == ('SYNTHETIC_HOST', 'SYNTHETIC_DB')
        assert read_from_cwd, '.env in the working directory was not used'

    def test_env_file_in_a_parent_of_cwd_is_not_used(self, tmp_path, monkeypatch):
        """Only the working directory itself counts: a parent's .env must not choose the server (#7 review)."""
        from dotenv import find_dotenv as real_find_dotenv

        from helpers.enums import ServerToConnect

        def write_env(folder, host):
            folder.mkdir(parents=True, exist_ok=True)
            env = folder / '.env'
            env.write_text(''.join(f'O3_{k}={v}\n' for k, v in _make_config(SERVER=host).items()), encoding='utf-8')
            return str(env)

        write_env(tmp_path / 'work', 'SYNTHETIC_PARENT_HOST')
        module_relative = write_env(tmp_path / 'checkout', 'SYNTHETIC_CHECKOUT_HOST')
        (tmp_path / 'work' / 'run1').mkdir()
        monkeypatch.chdir(tmp_path / 'work' / 'run1')
        # The module-relative walk (no usecwd) stands in for a source checkout's own .env.
        monkeypatch.setattr(mssql_module, 'find_dotenv',
                            lambda *a, usecwd=False, **k: real_find_dotenv(usecwd=True) if usecwd else module_relative)
        conn = MSSQLConnection.create_connection(ServerToConnect.O3)
        used_checkout = conn.host == 'SYNTHETIC_CHECKOUT_HOST'
        assert used_checkout, "a parent directory's .env was used"
