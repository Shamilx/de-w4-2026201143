"""Week 4 — resilient, idempotent sensor pipeline (AzTU, ID 2026201143)."""

import warnings

# The lab image ships a newer urllib3 than this requests release expects; the
# warning is noise in screenshots and does not affect behaviour.
warnings.filterwarnings("ignore", message="urllib3 .* doesn't match a supported version")

__version__ = "1.0.0"
