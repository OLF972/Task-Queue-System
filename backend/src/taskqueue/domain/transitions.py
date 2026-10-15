from taskqueue.adapters.postgres.models import JobStatus

ALLOWED = {
    JobStatus.QUEUED: {JobStatus.RUNNING},
    JobStatus.RUNNING: {JobStatus.QUEUED, JobStatus.SUCCEEDED, JobStatus.RETRY_WAIT, JobStatus.DEAD_LETTER},
    JobStatus.RETRY_WAIT: {JobStatus.QUEUED},
    JobStatus.DEAD_LETTER: {JobStatus.QUEUED},
}

def ensure_transition(current: JobStatus, target: JobStatus):
    if target not in ALLOWED.get(current, set()):
        raise ValueError(f"Illegal job transition: {current.value} -> {target.value}")
