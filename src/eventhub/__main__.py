"""python -m eventhub [--home DIR] [--instance NAME] [--port N] COMMAND"""
import sys

from eventhub.cli import main

if __name__ == "__main__":
    sys.exit(main())
