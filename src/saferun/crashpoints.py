import os
import signal

ENABLED_ENV = "CRASH_TESTS_ENABLED"
POINT_ENV = "CRASH_POINT"
MODE_ENV = "CRASH_MODE"

MODE_SIGNALS: dict[str, signal.Signals] = {
    "kill": signal.SIGKILL,
    "stop": signal.SIGSTOP,
}


def hit(name: str) -> None:
    """Trigger a configured process crash/stop at a named point, or do nothing.

    Must never be called inside an open database transaction.
    """
    if os.environ.get(ENABLED_ENV, "false").lower() != "true":
        return
    if os.environ.get(POINT_ENV) != name:
        return

    mode = os.environ.get(MODE_ENV, "kill")
    sig = MODE_SIGNALS.get(mode)
    if sig is None:
        raise ValueError(f"Unsupported {MODE_ENV}: {mode!r}; expected 'kill' or 'stop'")
    os.kill(os.getpid(), sig)
