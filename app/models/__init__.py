"""
Import all models here so Alembic can discover them.
Also ensures Base.metadata has all tables registered.
"""

from app.models.user import User, Organisation
from app.models.connector import RegisteredConnector
from app.models.schema_fingerprint import SchemaFingerprint
from app.models.schema_embedding import SchemaEmbedding
from app.models.knowledge_source import KnowledgeSource
from app.models.knowledge_embedding import KnowledgeEmbedding
from app.models.session import ConversationSession
from app.models.message import Message
from app.models.context_file import ContextFile
from app.models.token_log import TokenLog, TokenBudget

_all_ = [
    "User",
    "Organisation",
    "RegisteredConnector",
    "SchemaFingerprint",
    "SchemaEmbedding",
    "KnowledgeSource",
    "KnowledgeEmbedding",
    "ConversationSession",
    "Message",
    "ContextFile",
    "TokenLog",
    "TokenBudget",
]