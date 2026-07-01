"""
OpenAI embedding wrapper.
Single place for all embedding operations.
Batch support — avoids hitting rate limits.
"""

import asyncio
import logging
from typing import Any

import openai
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
    before_sleep_log,
)

from app.config import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()


class EmbeddingError(Exception):
    """Raised when embedding fails after retries."""
    pass


class Embedder:
    """
    OpenAI text-embedding-3-small wrapper.

    Features:
    - Async batch embedding
    - Automatic retry with backoff
    - Token count estimation before call
    - Rate limit aware

    Usage:
        embedder = get_embedder()
        vector = await embedder.embed_text("sales orders table")
        vectors = await embedder.embed_batch(["text1", "text2"])
    """

    def _init_(self):
        self._client = openai.AsyncOpenAI(
            api_key=settings.OPENAI_API_KEY,
        )
        self._model      = settings.OPENAI_EMBEDDING_MODEL
        self._dimensions = settings.OPENAI_EMBEDDING_DIMENSIONS
        self._batch_size = settings.OPENAI_EMBEDDING_BATCH_SIZE

    @retry(
        retry=retry_if_exception_type(
            (openai.RateLimitError, openai.APIConnectionError)
        ),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )
    async def embed_text(self, text: str) -> list[float]:
        """
        Embed a single text string.
        Returns 1536-dimensional vector.

        Cleans text before embedding:
        - Strip excess whitespace
        - Truncate if too long (8191 token limit)
        """
        cleaned = self._clean_text(text)
        if not cleaned:
            raise EmbeddingError("Cannot embed empty text")

        try:
            response = await self._client.embeddings.create(
                input=cleaned,
                model=self._model,
            )
            vector = response.data[0].embedding

            logger.debug(
                "embedder | Text embedded",
                extra={
                    "text_length": len(cleaned),
                    "vector_dim":  len(vector),
                },
            )
            return vector

        except openai.RateLimitError:
            logger.warning("embedder | Rate limit hit — will retry")
            raise
        except openai.APIConnectionError:
            logger.warning("embedder | Connection error — will retry")
            raise
        except openai.AuthenticationError as e:
            raise EmbeddingError(
                "OpenAI API key invalid. Check OPENAI_API_KEY."
            ) from e
        except Exception as e:
            raise EmbeddingError(
                f"Embedding failed: {e}"
            ) from e

    async def embed_batch(
        self,
        texts: list[str],
        show_progress: bool = False,
    ) -> list[list[float]]:
        """
        Embed multiple texts efficiently.
        Splits into batches to avoid rate limits.
        Preserves order — output[i] corresponds to texts[i].

        For large crawls (100s of tables) use this.
        For single query embedding use embed_text().
        """
        if not texts:
            return []

        cleaned = [self._clean_text(t) for t in texts]
        results: list[list[float]] = [[] for _ in cleaned]

        # Process in batches
        batches = [
            cleaned[i: i + self._batch_size]
            for i in range(0, len(cleaned), self._batch_size)
        ]

        logger.info(
            "embedder | Starting batch embedding",
            extra={
                "total_texts": len(texts),
                "batches":     len(batches),
                "batch_size":  self._batch_size,
            },
        )

        for batch_idx, batch in enumerate(batches):
            try:
                response = await self._client.embeddings.create(
                    input=batch,
                    model=self._model,
                )

                # Response items are ordered by index
                for item in response.data:
                    original_idx = batch_idx * self._batch_size + item.index
                    results[original_idx] = item.embedding

                if show_progress:
                    done = min((batch_idx + 1) * self._batch_size, len(texts))
                    logger.info(f"embedder | Progress: {done}/{len(texts)}")

                # Polite delay between batches
                if batch_idx < len(batches) - 1:
                    await asyncio.sleep(0.1)

            except openai.RateLimitError:
                logger.warning(
                    f"embedder | Rate limit on batch {batch_idx} — waiting 60s"
                )
                await asyncio.sleep(60)
                # Retry this batch
                response = await self._client.embeddings.create(
                    input=batch,
                    model=self._model,
                )
                for item in response.data:
                    original_idx = batch_idx * self._batch_size + item.index
                    results[original_idx] = item.embedding

            except Exception as e:
                raise EmbeddingError(
                    f"Batch {batch_idx} embedding failed: {e}"
                ) from e

        logger.info(
            "embedder | Batch embedding complete",
            extra={"total_embedded": len(texts)},
        )

        return results

    def _clean_text(self, text: str) -> str:
        """
        Prepare text for embedding.
        - Normalize whitespace
        - Truncate to ~8000 tokens (OpenAI limit is 8191)
        - Rough estimate: 1 token ≈ 4 characters
        """
        cleaned = " ".join(text.split())
        max_chars = 8000 * 4
        if len(cleaned) > max_chars:
            cleaned = cleaned[:max_chars]
            logger.debug(
                "embedder | Text truncated before embedding",
                extra={"original_len": len(text), "truncated_to": max_chars},
            )
        return cleaned


# ── Singleton ─────────────────────────────────────────────────────────────────

_embedder: Embedder | None = None


def get_embedder() -> Embedder:
    global _embedder
    if _embedder is None:
        _embedder = Embedder()
        logger.info("embedder | Embedder initialized")
    return _embedder