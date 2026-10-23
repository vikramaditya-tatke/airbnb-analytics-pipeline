"""Support ``python -m airbnb_pipeline`` as well as ``airbnb-ingest``."""

import sys

from .cli import main

sys.exit(main())
