"""MSSQL database connection management using pyodbc and .env configuration."""
import warnings
from pathlib import Path

import pyodbc
from dotenv import dotenv_values, find_dotenv

from helpers.enums import ServerToConnect, SQLAuthentication

_REQUIRED_KEYS = ['DRIVER', 'SERVER', 'DATABASE', 'SCHEMA', 'AUTH', 'USERID', 'PASSWORD']
_NEEDS_BRACES = frozenset(';{}')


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


class MSSQLConnection:
    """
    Class holds the MS SQL connections for the O3 and Aura databases.

    Config values are taken literally and quoted for ODBC when the connection string is built, so they must not be
    pre-braced (``PASSWORD={abc;def}`` is the password ``{abc;def}``). ``DRIVER`` is the exception: it may be
    given as ``{ODBC Driver 18 for SQL Server}`` or without the braces, and surrounding whitespace is stripped.
    ``.env`` is read with interpolation off, so ``${VAR}`` is kept as written. Every required key must have a value,
    including ``USERID`` and ``PASSWORD`` under Integrated auth.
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
            server and .env file.
        """
        # A .env in the working directory itself (not a parent: a stray .env higher up must never pick the server),
        # else the module-relative walk a bare dotenv_values() does, so a source checkout behaves as before. That walk
        # alone would search site-packages for an installed py-o3.
        cwd_env = Path.cwd() / '.env'
        # interpolate=False: values are literal, ${VAR} is not expanded (#84).
        env = dotenv_values(cwd_env if cwd_env.is_file() else find_dotenv(), interpolate=False)
        if sql_server == ServerToConnect.O3:
            # Strip the "O3_" prefix from .env keys (e.g., "O3_SERVER" -> "SERVER")
            # so the config dict uses generic key names for the constructor
            return cls({k.split('_')[1]: v for k, v in env.items() if 'O3' in k})
        elif sql_server == ServerToConnect.Aura:
            # Strip the "AURA_" prefix from .env keys (e.g., "AURA_DATABASE" -> "DATABASE")
            return cls({k.split('_')[1]: v for k, v in env.items() if 'AURA' in k})
        else:
            raise ValueError("Provided server not supported.")

    def __init__(self, config):
        # A bare key line in .env ("O3_PASSWORD") gives None. Name the keys, never the values (#83). This applies
        # to every required key, including USERID/PASSWORD under Integrated auth.
        empty = [k for k in _REQUIRED_KEYS if k in config and config[k] is None]
        if empty:
            raise ValueError(
                f"Config key(s) {', '.join(empty)} have no value in the .env file. "
                f"Required keys are: {', '.join(_REQUIRED_KEYS)}."
            )
        try:
            self.__driver = config['DRIVER']
            self.host = config['SERVER']
            self.database = config['DATABASE']
            self.schema = config['SCHEMA']
            self.authentication = SQLAuthentication(config['AUTH'].upper())
            self.__user = config['USERID']
            self.__password = config['PASSWORD']
        except KeyError as e:
            raise ValueError(
                f"Missing required config key {e}. "
                f"Required keys are: {', '.join(_REQUIRED_KEYS)}. "
                f"Keys must be prefixed with O3_* or AURA_* in the .env file "
                f"(e.g., O3_DRIVER, AURA_SERVER)."
            ) from e

        self.encrypt = config.get('ENCRYPT', 'yes')
        self.trust_server_cert = config.get('TRUSTSERVERCERTIFICATE', 'no')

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
