# graphregistry/adapters/persistence/mysql/repositories/rpo_indexdeploy.py
# Expose the same-server GraphSearch index deployment adapter under its canonical
# import path. The implementation remains solely in rpo_indexdeploy_ so existing
# underscore imports and new canonical imports share one class identity and behavior.
from graphregistry.adapters.persistence.mysql.repositories.rpo_indexdeploy_ import MySQLIndexDeploy

# Restrict wildcard imports to the sole supported adapter symbol.
__all__ = ["MySQLIndexDeploy"]
