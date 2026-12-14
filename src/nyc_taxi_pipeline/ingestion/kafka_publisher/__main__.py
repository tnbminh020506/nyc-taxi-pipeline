"""Guide 04: publish one committed pickup (or run the worker continuously)."""

from ..cli import run_scheduled_worker
from .pickup import publish_pickup


def main():
    run_scheduled_worker(publish_pickup, __doc__, role="pickup")


if __name__ == "__main__":
    main()
