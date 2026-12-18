from typing import Protocol, override, runtime_checkable


@runtime_checkable
class TaskRouter(Protocol):
    """
    Resolves task namespaces to a topic names.
    """

    def route_namespace(self, name: str) -> str: ...


class DefaultRouter(TaskRouter):
    """
    Stub router that resolves all namespaces to a default topic
    """

    @override
    def route_namespace(self, name: str) -> str:
        return "taskworker"
