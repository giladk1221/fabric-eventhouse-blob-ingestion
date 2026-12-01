"""Pure batch selection: whole manifests, bounded runs, and maximum-wait flushing."""
from datetime import datetime, timezone


def select_batch(candidates, policy, now=None):
    """Return (selected manifests, decision). Does not read or write any cloud resource.

    Candidate fields: path, files, bytes, committed_at (aware datetime), pending.
    Pending submissions are reconciled first and bypass minimum batch thresholds.
    """
    now = now or datetime.now(timezone.utc)
    trigger = policy['trigger']
    if trigger not in ('files', 'size', 'either'):
        raise ValueError('batch_trigger must be files, size, or either')
    min_files, max_files = policy['min_files'], policy['max_files']
    min_bytes, max_bytes = policy['min_bytes'], policy['max_bytes']
    max_wait = policy['max_wait_seconds']
    if not (1 <= min_files <= max_files <= 10000):
        raise ValueError('Require 1 <= min_files <= max_files <= 10000')
    if not (1 <= min_bytes <= max_bytes) or max_wait <= 0:
        raise ValueError('Require 0 < min_bytes <= max_bytes and max_wait_seconds > 0')
    pending = [x for x in candidates if x.get('pending')]
    eligible = pending or candidates
    selected, files, size = [], 0, 0
    for item in sorted(eligible, key=lambda x: (x['committed_at'], x['path'])):
        if not (1 <= item['files'] <= 1000) or item['bytes'] <= 0:
            raise ValueError('Each manifest must describe 1–1000 nonempty files')
        if item['files'] > max_files or item['bytes'] > max_bytes:
            raise ValueError('A manifest exceeds the run cap; split the producer manifest or increase the cap')
        if selected and (files + item['files'] > max_files or size + item['bytes'] > max_bytes):
            break
        selected.append(item)
        files += item['files']; size += item['bytes']
        if len(selected) == 10:
            break
    age = max(0, (now - selected[0]['committed_at']).total_seconds()) if selected else 0
    count_ready, size_ready = files >= min_files, size >= min_bytes
    threshold = count_ready if trigger == 'files' else size_ready if trigger == 'size' else count_ready or size_ready
    ready = bool(selected) and (bool(pending) or threshold or age >= max_wait)
    reason = ('no_ready_manifests' if not selected else 'recovery' if pending else
              'threshold' if threshold else 'maximum_wait' if age >= max_wait else 'below_threshold')
    return selected, {'ready':ready, 'reason':reason, 'files':files, 'bytes':size,
                      'oldest_age_seconds':age, 'max_wait_seconds':max_wait,
                      'trigger':trigger, 'manifest_count':len(selected)}
