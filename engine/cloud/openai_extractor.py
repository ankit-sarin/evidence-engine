"""OpenAI o4-mini cloud extraction arm for concordance study."""

import json
import logging
import os
import time

import openai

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



class OpenAIExtractor(CloudExtractorBase):
    """Cloud extraction using OpenAI o4-mini with reasoning_effort=high."""

    PROVIDER = "openai"

    def __init__(
        self,
        db_path: str,
        review_spec_path: str,
        api_key: str | None = None,
        arm_name: str | None = None,
    ):
        super().__init__(db_path, review_spec_path, arm_name=arm_name)
        key = api_key or os.environ.get("OPENAI_API_KEY")
        if not key:
            raise ValueError(
                "OpenAI API key required — pass api_key or set OPENAI_API_KEY"
            )
        # U29 (R800(f), N47): the SDK's own retries off, so one recorded call is one
        # HTTP send; the retry loop in `run` does the retrying.
        self.client = openai.OpenAI(api_key=key, max_retries=0)

    def request_payload(self, prompt: str) -> dict:
        """The complete outbound request: model, system + user messages, and the
        arm's declared parameters (C16). Hashed into `run_calls.request_hash`."""
        return {"model": self.model_string,
                "messages": outbound_messages(prompt),
                **dict(self.stage_cfg.options)}

    def _create(self, **payload):
        return self.client.chat.completions.create(**payload)

    def read_response(self, response) -> ResponseReading:
        """U29 (R800(c)–(e)): a `ChatCompletion`'s text, thinking and finish, read from
        the pinned type's fields. The required ones (`choices`, `message`, `content`,
        `finish_reason`) are read as attributes, so a response not in the SDK's shape
        raises; the optional `refusal` and the undeclared `reasoning_content` (read the
        same way at `extract_paper`) default to None. Truncated is finish_reason
        "length"; refused is "content_filter" or a non-empty `message.refusal` — when
        the refusal text is the only sign, the note says it is present; the text
        itself is not returned."""
        choice = response.choices[0]
        message = choice.message
        text, reason = message.content, choice.finish_reason
        thinking = getattr(message, "reasoning_content", None)
        if reason == "length":
            return ResponseReading(text, thinking, FINISH_TRUNCATED, "finish_reason", reason)
        if reason == "content_filter":
            return ResponseReading(text, thinking, FINISH_REFUSED, "finish_reason", reason)
        if getattr(message, "refusal", None):
            return ResponseReading(text, thinking, FINISH_REFUSED, "finish_reason", reason,
                                   "refusal text present")
        return ResponseReading(text, thinking, FINISH_COMPLETE, "finish_reason", reason)

    def extract_paper(self, paper_id: int, parsed_text: str) -> dict:
        """Extract a single paper via OpenAI o4-mini."""
        prompt = self.build_prompt(parsed_text)
        response = self.send(paper_id, prompt)

        # Extract content. finish_reason is read here and nowhere else in the
        # request path — INSTRUMENT-01 captures it because SPANLOSS-01 could not
        # tell truncation from a short response without it.
        choice = response.choices[0]
        content = choice.message.content or ""
        finish_reason = getattr(choice, "finish_reason", None)

        # Extract reasoning trace
        reasoning_trace = ""
        reasoning_content = getattr(
            response.choices[0].message, "reasoning_content", None
        )
        if reasoning_content:
            reasoning_trace = reasoning_content
        elif hasattr(response, "usage") and hasattr(response.usage, "completion_tokens_details"):
            details = response.usage.completion_tokens_details
            reasoning_toks = getattr(details, "reasoning_tokens", 0) if details else 0
            if reasoning_toks:
                reasoning_trace = f"Reasoning tokens used: {reasoning_toks}"

        # Parse JSON
        try:
            extracted_data = json.loads(content)
        except json.JSONDecodeError:
            logger.error("Paper %d: failed to parse OpenAI JSON response", paper_id)
            extracted_data = {"fields": [], "raw": content}

        # Token usage
        usage = response.usage
        input_tokens = usage.prompt_tokens if usage else 0
        output_tokens = usage.completion_tokens if usage else 0
        reasoning_tokens = 0
        if usage and hasattr(usage, "completion_tokens_details"):
            details = usage.completion_tokens_details
            reasoning_tokens = getattr(details, "reasoning_tokens", 0) if details else 0

        cost_usd = (
            input_tokens * self.cost_input_per_m / 1_000_000
            + output_tokens * self.cost_output_per_m / 1_000_000
        )

        # Parse into spans
        spans = self.parse_response_to_spans(extracted_data)

        return {
            "paper_id": paper_id,
            "finish_reason": finish_reason,
            "raw_content": content,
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
                "OpenAI extraction: %d pending, processing %d",
                total, len(pending),
            )

            from engine.utils.progress import ProgressReporter

            progress = ProgressReporter(len(pending), "Cloud o4-mini")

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

                # Retry logic — auth errors abort immediately, rate limits use long backoff
                result = None
                pending_at_ceiling = False
                for attempt in range(3):
                    try:
                        result = self.extract_with_completeness(pid, parsed_text)
                        break
                    except IncompleteExtractionError as exc:
                        # Already retried the identical request to exhaustion inside
                        # extract_with_completeness. Retrying again here would only
                        # multiply cost; fail the paper loudly and move on.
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
                    except openai.AuthenticationError as exc:
                        logger.critical(
                            "OpenAI API key is invalid or expired — aborting run: %s", exc,
                        )
                        raise
                    except openai.RateLimitError as exc:
                        retry_after = None
                        if hasattr(exc, "response") and exc.response is not None:
                            retry_after = exc.response.headers.get("retry-after")
                        wait = int(retry_after) if retry_after else 30 * (2 ** attempt)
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
                            logger.exception("Paper %d failed after 3 attempts: %s", pid, exc)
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
