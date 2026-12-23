"""MSSQL database connection management using pyodbc, configured from the environment or a .env file."""
import os
import warnings
from pathlib import Path

import pyodbc
from dotenv import dotenv_values, find_dotenv

from helpers.enums import ServerToConnect, SQLAuthentication

_REQUIRED_KEYS = ['DRIVER', 'SERVER', 'DATABASE', 'SCHEMA', 'AUTH', 'USERID', 'PASSWORD']
# USERID and PASSWORD are used only for SQL authentication; under AUTH=INTEGRATED they are not required (owner Q8).
_SQL_ONLY_KEYS = ('USERID', 'PASSWORD')
_INTEGRATED_REQUIRED_KEYS = [k for k in _REQUIRED_KEYS if k not in _SQL_ONLY_KEYS]
_REQUIRED_KEYS_TEXT = f"{', '.join(_REQUIRED_KEYS)} ({' and '.join(_SQL_ONLY_KEYS)} only when AUTH is SQL)"
_NEEDS_BRACES = frozenset(';{}')

SOURCE_ENVIRONMENT = 'environment'
SOURCE_DOTENV = '.env'
_SETTINGS_SWITCH = 'PY_O3_SETTINGS'
_SETTINGS_SWITCH_VALUE = 'environment'


def quote_odbc_value(value: str) -> str:
    """Quote one ODBC connection string value so the driver reads it back literally.

    A value that contains ``;``, ``{`` or ``}``, or has leading or trailing whitespace, is wrapped in braces with
    each ``}`` doubled (the msodbcsql / unixODBC rule). Any other value is returned unchanged, so plain values
    produce the same string as before.

    Args:
        value: The raw value, taken literally (hand-written braces are part of the value).

    Returns:
        The value as it should appear after ``keyword=``.
    """
    if any(c in _NEEDS_BRACES for c in value) or value != value.strip():
        return '{' + value.replace('}', '}}') + '}'
    return value


def _quote_odbc_driver(value: str) -> str:
    """Brace a driver name exactly once; ``{Name}``, ``Name`` and `` {Name} `` give the same result."""
    value = value.strip()
    if len(value) >= 2 and value[0] == '{' and value[-1] == '}':
        value = value[1:-1]
    return '{' + value.replace('}', '}}') + '}'


def odbc_connection_string(attributes: dict[str, str]) -> str:
    """Serialise ``keyword: value`` pairs into an ODBC connection string.

    Parameters
    ----------
    attributes: dict[str, str]
        Keywords and raw values. ``Driver`` (any case) may be given with or without one surrounding brace pair
        and is always braced once; every other value is quoted with :func:`quote_odbc_value`.

    Returns
    ----------
    str
        ``keyword=value`` pairs joined with ``;``. No value can add or override another keyword.
    """
    return ';'.join(f'{k}={_quote_odbc_driver(v) if k.upper() == "DRIVER" else quote_odbc_value(v)}'
                    for k, v in attributes.items())


class ConfigError(ValueError):
    """A connection setting is missing, empty or invalid.

    The text names keys, prefixes and the settings source, never a value, so it is safe to show an operator.
    """


class MSSQLConnection:
    """
    Class holds the MS SQL connections for the O3 and Aura databases.

    Settings are taken per prefix (``O3_``, ``AURA_``). When any process environment variable starts with the
    prefix, every key for it comes from the environment; otherwise it comes from the ``.env`` file. The two sources
    are never mixed for one prefix. Setting ``PY_O3_SETTINGS=environment`` makes the environment the only source and
    ``.env`` is never read. ``settings_source`` records which source a connection was built from.

    Config values are taken literally and quoted for ODBC when the connection string is built, so they must not be
    pre-braced (``PASSWORD={abc;def}`` is the password ``{abc;def}``). ``DRIVER`` is the exception: it may be
    given as ``{ODBC Driver 18 for SQL Server}`` or without the braces, and surrounding whitespace is stripped.
    ``.env`` is read with interpolation off, so ``${VAR}`` is kept as written; environment values are used exactly
    as set. Every required key must have a value; ``USERID`` and ``PASSWORD`` are required only for ``AUTH=SQL``
    and are ignored (absent, bare or empty is accepted) under ``AUTH=INTEGRATED``. From the environment an empty
    string counts as no value: it raises for a required key and means "unset" for ``ENCRYPT`` and
    ``TRUSTSERVERCERTIFICATE``. From ``.env`` only a bare key (no ``=``) counts as no value.

    Attributes
    ----------
    settings_source: str
        ``SOURCE_ENVIRONMENT`` (``'environment'``) or ``SOURCE_DOTENV`` (``'.env'``).
    """

    @classmethod
    def create_connection(cls, sql_server: ServerToConnect):
        """
        This method instantiates the database object using either the O3 or Aura
        ServerToConnect enum.

        Parameters
        ----------
        sql_server: ServerToConnect
            The type of server to connect.

        Returns
        ----------
        MSSQLConnection
            returns the MSSQLConnection object that is instantiated by the
            server and the environment or .env file.

        Raises
        ----------
        ConfigError
            If a setting is missing, empty or invalid, if ``PY_O3_SETTINGS`` holds anything but ``environment``, or
            if ``PY_O3_SETTINGS=environment`` and the server's prefix has no variable. The text never holds a value.
        """
        # Strip the prefix ("O3_SERVER" -> "SERVER") so the config dict uses generic key names for the constructor.
        if sql_server == ServerToConnect.O3:
            prefix = 'O3_'
        elif sql_server == ServerToConnect.Aura:
            prefix = 'AURA_'
        else:
            raise ConfigError("Provided server not supported.")

        # Read on every call, so it applies to whichever server is being created.
        switch = os.environ.get(_SETTINGS_SWITCH)
        if switch is not None and switch != _SETTINGS_SWITCH_VALUE:
            raise ConfigError(f"{_SETTINGS_SWITCH} has an unsupported value; "
                              f"the only accepted value is '{_SETTINGS_SWITCH_VALUE}'.")

        from_environment = {k[len(prefix):]: v for k, v in os.environ.items() if k.startswith(prefix)}
        if switch is not None and not from_environment:
            raise ConfigError(f"{_SETTINGS_SWITCH}={_SETTINGS_SWITCH_VALUE} but no {prefix}* variable is set in the "
                              f"environment. Required keys are: {_REQUIRED_KEYS_TEXT}.")
        if from_environment:
            return cls(from_environment, settings_source=SOURCE_ENVIRONMENT)

        # A .env in the working directory itself (not a parent: a stray .env higher up must never pick the server),
        # else the module-relative walk a bare dotenv_values() does, so a source checkout behaves as before. That walk
        # alone would search site-packages for an installed py-o3.
        cwd_env = Path.cwd() / '.env'
        # interpolate=False: values are literal, ${VAR} is not expanded (#84).
        env = dotenv_values(cwd_env if cwd_env.is_file() else find_dotenv(), interpolate=False)
        return cls({k[len(prefix):]: v for k, v in env.items() if k.startswith(prefix)},
                   settings_source=SOURCE_DOTENV)

    def __init__(self, config, settings_source: str = SOURCE_DOTENV):
        self.settings_source = settings_source
        from_environment = settings_source == SOURCE_ENVIRONMENT
        where = 'the environment' if from_environment else 'the .env file'
        # USERID and PASSWORD are required only for SQL auth (owner Q8, reverses #83 for Integrated). An AUTH that is
        # absent, empty or invalid keeps the full list; the AUTH checks below then name that key.
        auth_value = config.get('AUTH')
        integrated = isinstance(auth_value, str) and auth_value.upper() == SQLAuthentication.Integrated.value
        required = _INTEGRATED_REQUIRED_KEYS if integrated else _REQUIRED_KEYS
        # A bare key line in .env ("O3_PASSWORD") gives None; in the environment only the empty string can mean "no
        # value". Name the keys, never the values (#83). An empty string from .env ("O3_PASSWORD=") is still a value.
        empty = [k for k in required if k in config
                 and (config[k] is None or (from_environment and config[k] == ''))]
        if empty:
            raise ConfigError(
                f"Config key(s) {', '.join(empty)} have no value in {where}. "
                f"Required keys are: {_REQUIRED_KEYS_TEXT}."
            )
        missing = [k for k in required if k not in config]
        if missing:
            raise ConfigError(
                f"Missing required config key '{missing[0]}'. "
                f"Required keys are: {_REQUIRED_KEYS_TEXT}. "
                f"Keys must be prefixed with O3_* or AURA_* in {where} "
                f"(e.g., O3_DRIVER, AURA_SERVER)."
            )
        # Check AUTH here, not through SQLAuthentication(...): that ValueError quotes the value.
        auth = config['AUTH'].upper()
        allowed = [a.value for a in SQLAuthentication]
        if auth not in allowed:
            raise ConfigError(f"Config key AUTH must be one of {', '.join(allowed)} (in {where}).")
        self.__driver = config['DRIVER']
        self.host = config['SERVER']
        self.database = config['DATABASE']
        self.schema = config['SCHEMA']
        self.authentication = SQLAuthentication(auth)
        # Never part of an Integrated connection string, so they may be absent, None or empty there.
        self.__user = config.get('USERID')
        self.__password = config.get('PASSWORD')

        self.encrypt = config.get('ENCRYPT', 'yes')
        self.trust_server_cert = config.get('TRUSTSERVERCERTIFICATE', 'no')
        if from_environment:
            # An empty optional variable counts as unset, so the secure default applies.
            self.encrypt = self.encrypt or 'yes'
            self.trust_server_cert = self.trust_server_cert or 'no'

        if self.encrypt != 'yes':
            warnings.warn(
                "Encrypt is not set to 'yes'. Connection may not be secure.",
                UserWarning,
                stacklevel=2,
            )
        if self.trust_server_cert == 'yes':
            warnings.warn(
                "TrustServerCertificate is set to 'yes'. "
                "Server certificate will not be validated.",
                UserWarning,
                stacklevel=2,
            )

    def __repr__(self) -> str:
        return (f"MSSQLConnection(host={self.host!r}, database={self.database!r}, "
                f"schema={self.schema!r}, auth={self.authentication.value!r})")

    def __connection_string(self) -> dict[str, str]:
        if self.authentication == SQLAuthentication.SQL:
            return {
                "Driver": self.__driver,
                "Server": self.host,
                "Database": self.database,
                "Trusted_Connection": 'no',
                "UID": self.__user,
                "PWD": self.__password,
                "Encrypt": self.encrypt,
                "TrustServerCertificate": self.trust_server_cert
            }
        elif self.authentication == SQLAuthentication.Integrated:
            return {
                "Driver": self.__driver,
                "Server": self.host,
                "Database": self.database,
                "Trusted_Connection": 'yes',
                "Encrypt": self.encrypt,
                "TrustServerCertificate": self.trust_server_cert
            }
        else:
            raise ValueError("Provided server not supported.")

    def connection(self) -> pyodbc.Connection:
        """
        Provides access to the pyodbc.Connection object that is generated using the
        connection string of the object. That connection string is generated from the .env
        file and which server is being connected to.
        """
        return pyodbc.connect(odbc_connection_string(self.__connection_string()))


if __name__ == "__main__":
    pass
