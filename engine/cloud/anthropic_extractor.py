"""Anthropic Claude Sonnet 4.6 cloud extraction arm for concordance study."""

import json
import logging
import os
import re
import time

import anthropic

from engine.core.completeness import IncompleteExtractionError
from engine.core.extraction_events import is_run_fault

from engine.cloud.base import (
    FINISH_COMPLETE,
    FINISH_REFUSED,
    FINISH_TRUNCATED,
    CloudExtractorBase,
    CostCeilingReached,
    ResponseReading,
    outbound_messages,
)

logger = logging.getLogger(__name__)



class AnthropicExtractor(CloudExtractorBase):
    """Cloud extraction using Anthropic Claude Sonnet 4.6 with extended thinking."""

    PROVIDER = "anthropic"

    def __init__(
        self,
        db_path: str,
        review_spec_path: str,
        api_key: str | None = None,
        arm_name: str | None = None,
    ):
        super().__init__(db_path, review_spec_path, arm_name=arm_name)
        key = api_key or os.environ.get("ANTHROPIC_API_KEY")
        if not key:
            raise ValueError(
                "Anthropic API key required — pass api_key or set ANTHROPIC_API_KEY"
            )
        # U29 (R800(f), N47): the SDK's own retries off, so one recorded call is one
        # HTTP send; the retry loop in `run` does the retrying.
        self.client = anthropic.Anthropic(api_key=key, max_retries=0)

    def request_payload(self, prompt: str) -> dict:
        """The complete outbound request: model, parameters, the system
        instruction and the user turn (C16). Hashed into `run_calls.request_hash`."""
        system, user = outbound_messages(prompt)
        return {"model": self.model_string,
                **dict(self.stage_cfg.options),
                "system": system["content"],
                "messages": [user]}

    def _create(self, **payload):
        return self.client.messages.create(**payload)

    def read_response(self, response) -> ResponseReading:
        """U29 (R800(c)–(e)): a `Message`'s text, thinking and finish, read from the
        pinned type's fields. `content` and each block's `type`, `text` and `thinking`
        are read as attributes, so a response not in the SDK's shape raises; the
        optional `stop_reason` defaults to None. The text is the joined text blocks,
        the thinking the joined thinking blocks. Truncated is stop_reason
        "max_tokens"; refused is "refusal"."""
        blocks = list(response.content)
        text = "".join(b.text for b in blocks if b.type == "text")
        thinking = "\n".join(b.thinking for b in blocks if b.type == "thinking")
        reason = getattr(response, "stop_reason", None)
        if reason == "max_tokens":
            return ResponseReading(text, thinking, FINISH_TRUNCATED, "stop_reason", reason)
        if reason == "refusal":
            return ResponseReading(text, thinking, FINISH_REFUSED, "stop_reason", reason)
        return ResponseReading(text, thinking, FINISH_COMPLETE, "stop_reason", reason)

    def extract_paper(self, paper_id: int, parsed_text: str) -> dict:
        """Extract a single paper via Anthropic Claude Sonnet 4.6."""
        prompt = self.build_prompt(parsed_text)
        response = self.send(paper_id, prompt)

        # Anthropic's equivalent of finish_reason. Read from the response only —
        # the request above is untouched (INSTRUMENT-01).
        stop_reason = getattr(response, "stop_reason", None)

        # Extract thinking trace and text content from response blocks
        reasoning_trace = ""
        text_content = ""
        for block in response.content:
            if block.type == "thinking":
                reasoning_trace += block.thinking + "\n"
            elif block.type == "text":
                text_content += block.text

        reasoning_trace = reasoning_trace.strip()

        # Strip markdown ```json ... ``` fences if present
        clean_content = text_content.strip()
        if clean_content.startswith("```"):
            clean_content = re.sub(r"^```(?:json)?\s*", "", clean_content)
            clean_content = re.sub(r"\s*```\s*$", "", clean_content)

        # Parse JSON
        try:
            extracted_data = json.loads(clean_content)
        except json.JSONDecodeError:
            logger.error(
                "Paper %d: failed to parse Anthropic JSON response", paper_id
            )
            extracted_data = {"fields": [], "raw": text_content}

        # Token usage
        usage = response.usage
        input_tokens = usage.input_tokens if usage else 0
        output_tokens = usage.output_tokens if usage else 0

        # Anthropic may report cache/thinking tokens in usage
        reasoning_tokens = 0
        if hasattr(usage, "cache_creation_input_tokens"):
            pass  # cache tokens don't count as reasoning
        # Check for thinking tokens in usage if available
        if hasattr(usage, "thinking_tokens"):
            reasoning_tokens = usage.thinking_tokens or 0

        cost_usd = (
            input_tokens * self.cost_input_per_m / 1_000_000
            + output_tokens * self.cost_output_per_m / 1_000_000
        )

        # Parse into spans
        spans = self.parse_response_to_spans(extracted_data)

        return {
            "paper_id": paper_id,
            "finish_reason": stop_reason,
            "raw_content": text_content,
            "extracted_data": extracted_data,
            "reasoning_trace": reasoning_trace,
            "prompt_text": prompt,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "reasoning_tokens": reasoning_tokens,
            "cost_usd": cost_usd,
            "spans": spans,
        }

    def run(
        self,
        max_papers: int | None = None,
        max_cost_usd: float | None = None,
    ) -> dict:
        """Run extraction on pending papers."""
        # U33 (R843(b)): the paid figure and the two call counts start at zero for this
        # run, a ceiling not above zero is refused before any provider call, and the
        # one report line is printed on every exit (the finally below).
        self.begin_cost_accounting(max_cost_usd)
        stats = {"extracted": 0, "failed": 0, "total_cost": 0.0}
        try:
            pending = self.get_pending_papers(self.arm_name)
            total = len(pending)
            if max_papers:
                pending = pending[:max_papers]

            logger.info(
                "Anthropic extraction: %d pending, processing %d",
                total, len(pending),
            )

            from engine.utils.progress import ProgressReporter

            progress = ProgressReporter(len(pending), "Cloud Sonnet")

            for i, paper in enumerate(pending, 1):
                pid = paper["paper_id"]
                t_paper = time.time()

                try:
                    parsed_text = self.load_parsed_text(pid)
                except FileNotFoundError as exc:
                    logger.warning("Paper %d: %s — skipping", pid, exc)
                    stats["failed"] += 1
                    progress.report(pid, "FAILED", time.time() - t_paper)
                    continue

                # Retry logic — auth errors abort, rate limits use long backoff
                result = None
                pending_at_ceiling = False
                for attempt in range(3):
                    try:
                        result = self.extract_with_completeness(pid, parsed_text)
                        break
                    except IncompleteExtractionError as exc:
                        # The identical request was already re-issued to exhaustion
                        # inside extract_with_completeness. Fail the paper loudly.
                        logger.error("Paper %d: %s — marking FAILED, nothing stored", pid, exc)
                        stats["failed"] += 1
                        break
                    except CostCeilingReached as exc:
                        # U33 (R843(b)(3)): the paid figure passed the ceiling on an
                        # incomplete attempt with attempts left. Not re-asked, not
                        # retried: the paper is left pending, uncounted, nothing stored.
                        logger.warning("%s — stopping the run", exc)
                        pending_at_ceiling = True
                        break
                    except anthropic.AuthenticationError as exc:
                        logger.critical(
                            "Anthropic API key is invalid or expired — aborting run: %s", exc,
                        )
                        raise
                    except anthropic.RateLimitError as exc:
                        # 429: use retry-after header or exponential backoff (30s, 60s, 120s)
                        retry_after = None
                        if hasattr(exc, "response") and exc.response is not None:
                            retry_after = exc.response.headers.get("retry-after")
                        if retry_after:
                            wait = int(retry_after)
                        else:
                            wait = 30 * (2 ** attempt)
                        if attempt < 2:
                            logger.info(
                                "Paper %d: rate limited (attempt %d/3) — waiting %ds",
                                pid, attempt + 1, wait,
                            )
                            time.sleep(wait)
                        else:
                            logger.error(
                                "Paper %d failed after 3 rate-limited attempts: %s",
                                pid, exc,
                            )
                            stats["failed"] += 1
                    except Exception as exc:
                        if is_run_fault(exc):
                            raise
                        if attempt < 2:
                            wait = 2 ** (attempt + 1)
                            logger.warning(
                                "Paper %d attempt %d failed: %s — retrying in %ds",
                                pid, attempt + 1, exc, wait,
                            )
                            time.sleep(wait)
                        else:
                            logger.error(
                                "Paper %d failed after 3 attempts: %s", pid, exc
                            )
                            stats["failed"] += 1

                if result is None:
                    if not pending_at_ceiling:
                        progress.report(pid, "FAILED", time.time() - t_paper)
                    if self.stop_at_cost_ceiling():
                        break
                    continue

                try:
                    self.store_result(
                        paper_id=pid,
                        arm=self.arm_name,
                        model_string=self.model_string,
                        extracted_data=result["extracted_data"],
                        reasoning_trace=result["reasoning_trace"],
                        prompt_text=result["prompt_text"],
                        input_tokens=result["input_tokens"],
                        output_tokens=result["output_tokens"],
                        reasoning_tokens=result["reasoning_tokens"],
                        cost_usd=result["cost_usd"],
                        spans=result["spans"],
                    )
                except Exception as exc:
                    if is_run_fault(exc):
                        raise
                    logger.exception(
                        "Paper %d: store_result failed: %s", pid, exc,
                    )
                    stats["failed"] += 1
                    progress.report(pid, "FAILED", time.time() - t_paper)
                    if self.stop_at_cost_ceiling():
                        break
                    continue

                stats["extracted"] += 1
                stats["total_cost"] += result["cost_usd"]
                progress.report(pid, "EXTRACTED", time.time() - t_paper)

                if self.stop_at_cost_ceiling():
                    break

            progress.summary()

            # Post-extraction distribution check
            monitor = self.run_distribution_check(stats)
            if not monitor["skipped"]:
                stats["distribution_monitor"] = monitor

            return stats
        finally:
            self.finish_cost_accounting(stats)
