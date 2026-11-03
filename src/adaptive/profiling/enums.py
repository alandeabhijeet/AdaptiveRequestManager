from enum import Enum

class ResourceType(Enum):
    """
    Supported resource types for developer-instrumented operations.
    """
    DATABASE = "database"
    CPU = "cpu"
    EXTERNAL = "external"
    REDIS = "redis"
    QUEUE = "queue"
    THREAD_POOL = "thread_pool"