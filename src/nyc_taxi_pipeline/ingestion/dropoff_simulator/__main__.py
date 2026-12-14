"""Guide 05: publish due dropoffs (or run the worker continuously)."""

from ..cli import run_scheduled_worker
from . import publish_dropoff


def main():
    run_scheduled_worker(publish_dropoff, __doc__, role="dropoff")


if __name__ == "__main__":
    main()
