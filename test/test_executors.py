import asyncio
import functools
from collections.abc import Awaitable, Callable
from typing import Any, cast
from unittest.mock import Mock

import anyio
import pytest

from pgqueuer.db import Driver
from pgqueuer.domain.types import CronEntrypoint, CronExpression, QueueEntrypoint
from pgqueuer.executors import (
    EntrypointExecutor,
    EntrypointExecutorParameters,
    ScheduleExecutor,
    ScheduleExecutorFactoryParameters,
    is_async_callable,
    wants_context,
)
from pgqueuer.models import Context, Job, Schedule, ScheduleContext
from pgqueuer.qm import QueueManager
from pgqueuer.sm import SchedulerManager
from test.helpers import mocked_job

# NOTE: Resources feature branch (pseudo-branch: feature/context-resources)
# Tests updated to explicitly pass a resources mapping to Context to document new API.


@pytest.mark.parametrize("accepts_context", [False, True])
def test_sync_entrypoint_raises_type_error(accepts_context: bool) -> None:
    def sync_fn(job: Job) -> None:
        pass

    with pytest.raises(TypeError, match="must be async"):
        EntrypointExecutor(
            EntrypointExecutorParameters(
                concurrency_limit=10,
                func=sync_fn,  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
                accepts_context=accepts_context,
            )
        )


async def test_entrypoint_executor_forward_reference_with_flag(apgdriver: Driver) -> None:
    contexts: list[Context] = []

    async def async_function(job: Job, context: "Context") -> None:
        contexts.append(context)

    executor = EntrypointExecutor(
        EntrypointExecutorParameters(
            concurrency_limit=10,
            func=async_function,
            accepts_context=True,
        )
    )
    job = mocked_job(payload=b"context_forward_ref")
    job_context = Context(anyio.CancelScope(), resources={"marker": "forward"})

    assert executor.parameters.accepts_context

    await executor.execute(job, job_context)
    assert contexts
    assert contexts[0] is job_context


async def handler_no_context(job: Job) -> None: ...
async def handler_positional_context(job: Job, ctx: Context) -> None: ...
async def handler_positional_only_context(job: Job, ctx: Context, /) -> None: ...
async def handler_string_context(job: Job, ctx: "Context") -> None: ...
async def handler_context_first(ctx: Context) -> None: ...
async def handler_unannotated_second(job: Job, ctx) -> None: ...  # type: ignore[no-untyped-def]  # noqa: ANN001
async def handler_unrelated_second(job: Job, config: dict[str, Any] | None = None) -> None: ...
async def handler_keyword_only_context(job: Job, *, ctx: Context) -> None: ...
async def handler_var_positional(job: Job, *args: object) -> None: ...
async def handler_var_keyword(job: Job, **kwargs: object) -> None: ...
async def handler_no_params() -> None: ...
async def handler_schedule_context(job: Job, ctx: ScheduleContext) -> None: ...


@pytest.mark.parametrize(
    ("func", "context_type", "expected"),
    [
        pytest.param(handler_no_context, Context, False, id="no-second-param"),
        pytest.param(handler_positional_context, Context, True, id="positional-or-keyword"),
        pytest.param(handler_positional_only_context, Context, True, id="positional-only"),
        pytest.param(handler_string_context, Context, True, id="string-forward-ref"),
        pytest.param(handler_context_first, Context, True, id="context-in-first-slot"),
        pytest.param(handler_unannotated_second, Context, False, id="unannotated-second"),
        pytest.param(handler_unrelated_second, Context, False, id="unrelated-second"),
        pytest.param(handler_keyword_only_context, Context, False, id="keyword-only-excluded"),
        pytest.param(handler_var_positional, Context, False, id="var-positional-excluded"),
        pytest.param(handler_var_keyword, Context, False, id="var-keyword-excluded"),
        pytest.param(handler_no_params, Context, False, id="no-params"),
        pytest.param(handler_schedule_context, ScheduleContext, True, id="schedulecontext-match"),
        pytest.param(handler_schedule_context, Context, False, id="schedulecontext-not-context"),
        pytest.param(handler_positional_context, ScheduleContext, False, id="context-not-schedule"),
    ],
)
def test_wants_context_matrix(
    func: Callable[..., Awaitable[None]],
    context_type: type,
    expected: bool,
) -> None:
    assert wants_context(func, context_type) is expected


def test_wants_context_unwraps_partial() -> None:
    async def handler(prefix: str, job: Job, ctx: Context) -> None: ...

    # functools.partial drops the bound leading argument; ctx stays positional.
    assert wants_context(functools.partial(handler, "prefix"), Context)


def test_wants_context_partial_keyword_binding_excludes_context() -> None:
    async def handler(job: Job, ctx: Context) -> None: ...

    # Binding ctx by keyword turns it keyword-only, so it is no longer positionally bindable.
    # The bound value is never used — wants_context only inspects the signature.
    bound = functools.partial(handler, ctx=cast(Context, object()))
    assert not wants_context(bound, Context)


def test_wants_context_detects_callable_object() -> None:
    class Handler:
        async def __call__(self, job: Job, ctx: Context) -> None: ...

    assert wants_context(Handler(), Context)


def test_wants_context_false_when_annotations_unresolvable() -> None:
    async def handler(job: Job, ctx: Context, extra: object) -> None: ...

    # eval_str fails on the unresolvable ref, so detection degrades to False even though a
    # Context parameter is present (documents the all-or-nothing fallback in the except branch).
    handler.__annotations__["extra"] = "Undefined_Name_For_Test"
    assert not wants_context(handler, Context)


def test_entrypoint_auto_detects_context() -> None:
    qm = QueueManager(Mock())

    @qm.entrypoint("with_context")
    async def with_context(job: Job, ctx: Context) -> None: ...

    @qm.entrypoint("without_context")
    async def without_context(job: Job) -> None: ...

    @qm.entrypoint("unrelated_second")
    async def unrelated_second(job: Job, config: dict[str, Any] | None = None) -> None: ...

    assert qm.entrypoint_registry[QueueEntrypoint("with_context")].parameters.accepts_context
    assert not qm.entrypoint_registry[QueueEntrypoint("without_context")].parameters.accepts_context
    assert not qm.entrypoint_registry[
        QueueEntrypoint("unrelated_second")
    ].parameters.accepts_context


def test_entrypoint_explicit_flag_overrides_detection() -> None:
    qm = QueueManager(Mock())

    @qm.entrypoint("forced_off", accepts_context=False)
    async def forced_off(job: Job, ctx: Context) -> None: ...

    @qm.entrypoint("forced_on", accepts_context=True)
    async def forced_on(job: Job) -> None: ...

    assert not qm.entrypoint_registry[QueueEntrypoint("forced_off")].parameters.accepts_context
    assert qm.entrypoint_registry[QueueEntrypoint("forced_on")].parameters.accepts_context


async def _async_fn(job: Job) -> None:
    await asyncio.sleep(0)


def _sync_fn(job: Job) -> None:
    pass


class _AsyncCallable:
    async def __call__(self, job: Job) -> None:  # pragma: no cover - trivial
        await asyncio.sleep(0)


class _SyncCallable:
    def __call__(self, job: Job) -> None:  # pragma: no cover - trivial
        pass


class _AsyncMethodHolder:
    async def method(self, job: Job) -> None:
        await asyncio.sleep(0)


class _SyncMethodHolder:
    def method(self, job: Job) -> None:
        pass


def _build_basic_cases() -> list[tuple[object, bool, str]]:
    """Build (callable, expected, label) tuples for basic is_async_callable tests."""
    return [
        (_async_fn, True, "async_function"),
        (_sync_fn, False, "sync_function"),
        (functools.partial(_async_fn), True, "partial_async_function"),
        (functools.partial(_sync_fn), False, "partial_sync_function"),
        (_AsyncMethodHolder().method, True, "async_class_method"),
        (_SyncMethodHolder().method, False, "sync_class_method"),
        (_AsyncCallable(), True, "async_callable_instance"),
        (_SyncCallable(), False, "sync_callable_instance"),
    ]


@pytest.mark.parametrize(
    "fn, expected, label",
    _build_basic_cases(),
    ids=[c[2] for c in _build_basic_cases()],
)
def test_is_async_callable_basic(fn: object, expected: bool, label: str) -> None:
    assert is_async_callable(fn) is expected


def test_is_async_callable_sync_wrapper_returning_coroutine() -> None:
    """Sync def that returns a coroutine object should be classified as sync."""

    async def base(job: Job) -> None:
        await asyncio.sleep(0)

    def sync_decorator(f: Callable[[Job], Awaitable[None]]) -> Callable[[Job], Awaitable[None]]:
        @functools.wraps(f)
        def wrapper(job: Job) -> Awaitable[None]:
            return f(job)

        return wrapper

    assert is_async_callable(sync_decorator(base)) is False


@pytest.mark.parametrize("accepts_context", [False, True])
def test_sync_schedule_executor_raises_type_error(accepts_context: bool) -> None:
    def sync_fn(schedule: Schedule) -> None:
        pass

    with pytest.raises(TypeError, match="async"):
        ScheduleExecutor(
            ScheduleExecutorFactoryParameters(
                entrypoint=CronEntrypoint("sync_sched"),
                expression=CronExpression("* * * * *"),
                func=sync_fn,  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
                clean_old=False,
                accepts_context=accepts_context,
            )
        )


def test_sync_schedule_decorator_raises_type_error() -> None:
    sm = SchedulerManager(Mock())

    def sync_fn(schedule: Schedule) -> None:
        pass

    with pytest.raises(TypeError, match="async"):
        sm.schedule("sync_sched", "* * * * *")(sync_fn)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
