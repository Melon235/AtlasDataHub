"""Department round robin, FIFO within an eligible department, with per-user isolation."""

from collections import Counter

from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.schemas.quota import DispatchQueue, Limits, Slot


def pick(queue: DispatchQueue, limits: Limits) -> Slot | None:
    if not limits.enabled or len(queue.running) >= limits.tenant_slots:
        return None
    by_department = Counter(slot.department for slot in queue.running)
    by_user = Counter(slot.owner for slot in queue.running)
    heads: dict[str, Slot] = {}
    for slot in queue.waiting:
        if (
            by_department[slot.department] < limits.department_slots
            and by_user[slot.owner] < limits.user_slots
        ):
            heads.setdefault(slot.department, slot)
    if not heads:
        return None
    next_groups = [name for name in heads if name > queue.last_department]
    return heads[min(next_groups or heads)]


def remove(queue: DispatchQueue, ref: str) -> DispatchQueue:
    remaining = tuple(s for s in queue.waiting if s.ref != ref)
    running = tuple(s for s in queue.running if s.ref != ref)
    if len(queue.waiting) + len(queue.running) - len(remaining) - len(running) != 1:
        raise PersistenceError("Invalid dispatch membership")
    return queue.model_copy(update={"waiting": remaining, "running": running})
