from datetime import timedelta
from typing import Final

CLOUD_OAUTH_HOST: Final = "r1-2.qvcloud.net"
CLOUD_OAUTH_PATH: Final = "/qvoauthv2/token"
CLOUD_API_HOST: Final = "tdkopenapir1.qvcloud.net"
CLOUD_SERVER_INFO_PATH: Final = "/openapi-tdk/client/user/findUserServerInfo"
CLOUD_SYNC_PATH: Final = "/openapi-tdk/devctr/synccontrol/singledev"
CLOUD_JUS_HOST: Final = "r1-1.qvcloud.net"
JUS_PATH_UP: Final = "/auth/user;jus_duplex=up"
JUS_PATH_DOWN: Final = "/auth/user;jus_duplex=down"
JUS_TIMEOUT: Final = 20.0
JUS_SESSION_TTL: Final = 20 * 60
CLOUD_OEM_ID: Final = "G0053,A0053"
CLOUD_APP_ID: Final = "4053"
CLOUD_CLIENT_TYPE: Final = "0"
DEFAULT_REGION_ID: Final = 1
CLOUD_TIMEOUT: Final = 20.0
TOKEN_REFRESH_MARGIN: Final = timedelta(minutes=5)
OAUTH_RESULT_PASSWORD_ERROR: Final = -20
