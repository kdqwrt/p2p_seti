
from enum import IntEnum


PROTOCOL_VERSION = 1


HEADER_SIZE = 24
MAX_FRAME_PAYLOAD = 65_536


# Битовые флаги заголовка Frame (16 бит).

# Сообщение является ответом на RPC-запрос.
FLAG_RESPONSE = 0x0001

# Сообщение содержит информацию об ошибке.
FLAG_ERROR = 0x0002

# Флаг фрагментации.
# В версии протокола 1 фрагментация не поддерживается.
FLAG_FRAGMENT = 0x0004

# Биты 3–15 зарезервированы.
FLAG_RESERVED_MASK = 0xFFF8

# Все определённые биты.
FLAG_KNOWN_MASK = (
    FLAG_RESPONSE
    | FLAG_ERROR
    | FLAG_FRAGMENT
)



class MessageType(IntEnum):

    PING = 0x01
    PONG = 0x02

    FIND_NODE_REQUEST = 0x03
    FIND_NODE_RESPONSE = 0x04


    STORE_REQUEST = 0x05
    STORE_RESPONSE = 0x06
    FIND_VALUE_REQUEST = 0x07
    FIND_VALUE_RESPONSE = 0x08


    STORE_ALIAS_REQUEST = 0x09
    STORE_ALIAS_RESPONSE = 0x0A
    FIND_ALIAS_REQUEST = 0x0B
    FIND_ALIAS_RESPONSE = 0x0C


    # Построение и управление туннелями.
    TUNNEL_BUILD = 0x0D
    TUNNEL_BUILD_OK = 0x0E
    TUNNEL_BUILD_FAIL = 0x0F

    # Передача через построенный туннель.
    TUNNEL_DATA = 0x10
    TUNNEL_ACK = 0x11
    TUNNEL_CLOSE = 0x12

    # Сквозные прикладные сообщения.
    APP_MESSAGE = 0x13
    APP_ACK = 0x14

    TUNNEL_COMMIT = 0x15
    TUNNEL_COMMIT_OK = 0x16

    # Контроль работоспособности туннелей.
    TUNNEL_HEALTH_CHECK = 0x17
    TUNNEL_HEALTH_ACK = 0x18

    TUNNEL_CLOSE_ACK = 0x19

    ERROR = 0x7F
