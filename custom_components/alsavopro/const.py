"""Constants for Alsavo Pro pool heater integration."""

SERIAL_NO = "serial_no"
DOMAIN = "alsavopro"

CONNECTION_TYPE = "connection_type"
CONNECTION_TYPE_CLOUD = "cloud"
CONNECTION_TYPE_LOCAL = "local"
CLOUD_IP = "47.254.157.150"
CLOUD_PORT = "51192"
DEFAULT_LOCAL_PORT = "1194"

POWER_MODE_MAP = {
    0: 'Silent',
    1: 'Smart',
    2: 'Powerful'
}
# Static mapping of operating modes to config keys
MODE_TO_CONFIG = {0: 2,  # Cool
                  1: 1,  # Heat
                  2: 3}  # Auto

# Errors
NO_WATER_FLUX = "No water flux or water flow switch failure.\n\r"
WATER_TEMP_TOO_LOW = "Water temperature (T2) too low protection under cooling mode.\n\r"

# Retry at most once after the first attempt.
MAX_UPDATE_RETRIES = 1
MAX_SET_CONFIG_RETRIES = 1
UDP_RESPONSE_TIMEOUT = 5
# A poll includes two authentication exchanges and one data exchange.
UPDATE_ATTEMPT_TIMEOUT = 18
SET_ATTEMPT_TIMEOUT = 12
RETRY_DELAY = 0.5
# Do not discard a recent, confirmed reading for a single missed poll.
STALE_DATA_GRACE_SECONDS = 60

# Flow-interlocked controllers can temporarily miss more local UDP polls.
WATER_FLOW_GRACE_SECONDS = 180
