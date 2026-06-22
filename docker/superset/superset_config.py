import os

# 仅本地开发：元数据用 SQLite，落在持久化卷 /app/superset_home
SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "change-me")
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"
SQLALCHEMY_TRACK_MODIFICATIONS = False

# SQLite 不支持并发写，单容器本地够用；关掉相关安全限制以便启动
PREVENT_UNSAFE_DB_CONNECTIONS = False
TALISMAN_ENABLED = False
WTF_CSRF_ENABLED = False
