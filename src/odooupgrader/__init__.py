"""
OdooUpgrader - Professional Odoo database upgrade tool
"""

__version__ = "0.4.0"
__author__ = "Fasil"
__email__ = "fasilwdr@hotmail.com"

from .core import OdooUpgrader
from .errors import UpgradeError

__all__ = ["OdooUpgrader", "UpgradeError"]
