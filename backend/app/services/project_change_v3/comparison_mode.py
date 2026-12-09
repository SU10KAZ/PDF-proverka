"""Run-local algorithm selection, independent of model and reasoning depth."""
from contextlib import contextmanager
from contextvars import ContextVar

STANDARD = "standard"
SUBJECTS = "subjects"
HYBRID = "hybrid"  # «V2 — гибридный»: текст потоком, чертежи по карте, сверка остатков
MODES = (STANDARD, SUBJECTS, HYBRID)
LABELS = {STANDARD: "Стандартный", SUBJECTS: "По инженерным предметам (эксперимент)",
          HYBRID: "V2 — гибридный"}
_MODE = ContextVar("projectchange_comparison_mode", default=STANDARD)


def current():
    return _MODE.get()


@contextmanager
def selected(mode):
    if mode not in MODES:
        raise ValueError("comparison_mode must be standard, subjects or hybrid")
    if mode == HYBRID:
        from .hybrid_search import enabled
        if not enabled():
            raise ValueError("режим «V2 — гибридный» выключен на этой установке")
    token = _MODE.set(mode)
    try:
        yield
    finally:
        _MODE.reset(token)


def provenance():
    if current() == STANDARD:
        return {"comparison_mode": STANDARD}
    if current() == HYBRID:
        from .hybrid_search import contract_provenance
        return {"comparison_mode": HYBRID, **contract_provenance()}
    from .subject_contracts import VERSION, CONTRACT_SHA256
    return {"comparison_mode": SUBJECTS, "subject_method_version": VERSION,
            "subject_contract_sha256": CONTRACT_SHA256}
