"""Regenerate the four sequence-diagram figures: python3 tools/genseq.py figures (run from latex/)."""
import math, sys
from pathlib import Path
OUT = Path(sys.argv[1])

def lines_for(text, width):
    plain = text.replace('\\\\', '\n')
    n = 0
    for part in plain.split('\n'):
        n += max(1, math.ceil(len(part) * 0.15 / max(width, 0.5)))
    return n

def gen(name, parts, steps, actor_w=2.8):
    xs = {p: x for p, _, x in parts}
    out = [r'\begin{tikzpicture}']
    for p, label, x in parts:
        out.append(r'\node[actor=%.2fcm] (%s) at (%.2f,0) {%s};' % (actor_w, p, x, label))
    y = -0.75
    num = 0
    stack = []
    for st in steps:
        kind = st[0]
        if kind in ('msg', 'rmsg'):
            _, a, b, text = st[:4]
            num += 1
            w = max(abs(xs[b] - xs[a]) - 0.4, 2.4)
            n = lines_for(text, w)
            y -= 0.42 + 0.30 * n
            out.append(r'\draw[%s] (%.2f,%.2f) -- node[mlabel=%.2fcm] {\textbf{%d}\enspace %s} (%.2f,%.2f);'
                       % (kind, xs[a], y, w, num, text, xs[b], y))
            y -= 0.15
        elif kind == 'self':
            _, a, text = st[:3]
            num += 1
            w = st[3] if len(st) > 3 else 3.0
            n = lines_for(text, w)
            y -= 0.35
            out.append(r'\draw[msg] (%.2f,%.2f) -- ++(0.45,0) -- ++(0,-0.4) -- ++(-0.45,0);' % (xs[a], y))
            out.append(r'\node[selflabel=%.2fcm] at (%.2f,%.2f) {\textbf{%d}\enspace %s};' % (w, xs[a] + 0.55, y - 0.2, num, text))
            y -= max(0.55, 0.3 * n) + 0.15
        elif kind == 'note':
            _, a, b, text = st
            x1, x2 = xs[a] - 1.0, xs[b] + 1.0
            n = lines_for(text, x2 - x1 - 0.3)
            y -= 0.25
            out.append(r'\node[note=%.2fcm, anchor=north] at (%.2f,%.2f) {%s};' % (x2 - x1 - 0.3, (x1 + x2) / 2, y, text))
            y -= 0.32 * n + 0.35
        elif kind == 'frame':
            _, tag, cond, a, b = st
            x1, x2 = xs[a] - st_pad(a, xs, stack), xs[b] + st_pad(b, xs, stack)
            y -= 0.2
            stack.append((x1, x2, y))
            out.append(r'\node[frametag] at (%.2f,%.2f) {%s};' % (x1, y, tag))
            out.append(r'\node[framecond] at (%.2f,%.2f) {[%s]};' % (x1 + 0.55 + 0.08 * len(tag), y, cond))
            y -= 0.45
        elif kind == 'else':
            _, tag, cond = st
            x1, x2, _top = stack[-1]
            y -= 0.15
            out.append(r'\draw[frame, dashed] (%.2f,%.2f) -- (%.2f,%.2f);' % (x1, y, x2, y))
            if tag:
                out.append(r'\node[frametag] at (%.2f,%.2f) {%s};' % (x1, y, tag))
                out.append(r'\node[framecond] at (%.2f,%.2f) {[%s]};' % (x1 + 0.55 + 0.08 * len(tag), y, cond))
            else:
                out.append(r'\node[framecond] at (%.2f,%.2f) {[%s]};' % (x1 + 0.05, y, cond))
            y -= 0.45
        elif kind == 'end':
            x1, x2, top = stack.pop()
            y -= 0.25
            out.append(r'\draw[frame] (%.2f,%.2f) rectangle (%.2f,%.2f);' % (x1, top, x2, y))
            y -= 0.1
    y -= 0.35
    life = [r'\draw[life] (%s.south) -- (%.2f,%.2f);' % (p, x, y) for p, _, x in parts]
    out = out[:1 + len(parts)] + [r'\begin{scope}[on background layer]'] + life + [r'\end{scope}'] + out[1 + len(parts):]
    out.append(r'\end{tikzpicture}')
    (OUT / name).write_text('\n'.join(out) + '\n')

def st_pad(p, xs, stack):
    return 1.1 - 0.25 * len(stack)

E = r'\_'
# Fig. 3.1 acquisition
gen('fig-3-1.tex',
    [('GD', 'GDELT 2.0 Portal', 0), ('ING', 'Ingestion Job', 4.2), ('GCS', 'GCS Bronze\\\\(create-only)', 8.4),
     ('PG', 'PostgreSQL\\\\(control \\& slot ledger)', 12.6), ('K', 'Kafka\\\\(events · mentions · gkg)', 16.8)],
    [('msg', 'ING', 'GD', 'Discover files (coverage plan / lastupdate*.txt)'),
     ('rmsg', 'GD', 'ING', 'File URLs, sizes, upstream MD5'),
     ('msg', 'ING', 'GD', 'Download ZIP archive'),
     ('self', 'ING', 'Verify MD5 and ZIP structure, compute SHA-256', 3.2),
     ('msg', 'ING', 'GCS', 'Upload ZIP (if' + E + 'generation' + E + 'match=0, SHA-256 metadata)'),
     ('frame', 'alt', 'Object already exists', 'ING', 'GCS'),
     ('rmsg', 'GCS', 'ING', '412 Precondition Failed'),
     ('msg', 'ING', 'GCS', 'Read existing SHA-256 (reuse if identical, fail if different)'),
     ('else', '', 'Created'),
     ('rmsg', 'GCS', 'ING', '200 OK (generation pinned)'),
     ('end',),
     ('msg', 'ING', 'GCS', 'Write source manifest'),
     ('msg', 'ING', 'PG', 'Register file version; slot ledger = ACQUIRED'),
     ('frame', 'opt', 'Incremental / replay path', 'ING', 'K'),
     ('msg', 'ING', 'K', 'Produce rows (idempotent producer, acks=all)'),
     ('msg', 'ING', 'K', 'flush() --- fail closed on any unresolved delivery'),
     ('msg', 'ING', 'PG', 'Write completion marker (offset ranges, digest, rejects); PUBLISHED'),
     ('end',)], actor_w=3.0)
# Fig. 3.7 receipted commit
gen('fig-3-7.tex',
    [('WR', 'Serialized writer\\\\(bootstrap or stream)', 0), ('PG', 'PostgreSQL\\\\(operations \\& catalog)', 6.4),
     ('ICE', 'Iceberg table on GCS', 12.8)],
    [('msg', 'WR', 'PG', 'Look up receipt for (operation, step)'),
     ('frame', 'alt', 'Receipt exists', 'WR', 'ICE'),
     ('rmsg', 'PG', 'WR', 'Committed snapshot + logical digest (skip step)'),
     ('else', '', 'Not committed'),
     ('msg', 'WR', 'ICE', 'Write Parquet data/delete files + manifest'),
     ('msg', 'WR', 'PG', 'Atomic compare-and-swap of metadata pointer\\\\(snapshot properties: operation, step, digest)'),
     ('frame', 'alt', 'Swap succeeds', 'WR', 'PG'),
     ('rmsg', 'PG', 'WR', 'New snapshot pinned'),
     ('msg', 'WR', 'PG', 'Persist commit receipt'),
     ('else', '', 'Outcome uncertain (network / crash)'),
     ('rmsg', 'PG', 'WR', 'Operation stays UNRESOLVED until reconciled'),
     ('end',),
     ('end',)], actor_w=3.4)
# Fig. 5.2 micro-batch lifecycle
gen('fig-5-2.tex',
    [('K', 'Kafka (offsets)', 0), ('CK', 'Spark checkpoint\\\\(offsets/, commits/)', 4.2),
     ('FB', 'foreachBatch\\\\(batchId)', 8.4), ('ICE', 'Iceberg on GCS\\\\(atomic snapshots)', 12.6),
     ('PG', 'PostgreSQL\\\\(ledger \\& receipts)', 16.8)],
    [('msg', 'K', 'CK', 'Record batch offset range in offsets/n'),
     ('msg', 'CK', 'FB', 'Invoke foreachBatch(batchId)'),
     ('msg', 'FB', 'ICE', 'Step 1: dedup-append observations \\& quarantine (check receipt)'),
     ('msg', 'FB', 'ICE', 'Step 2: key-scoped canonical MERGE (check receipt)'),
     ('msg', 'FB', 'PG', 'Step 3: one transaction --- ledger CONSUMED, changed quarters Q*'),
     ('msg', 'FB', 'CK', 'Return → write commits/n (a crash before here replays batchId)'),
     ('note', 'ICE', 'PG', 'Gold driver (separate process): freeze plan → recompute quarters \\& endpoints → swap Gold head')],
    actor_w=3.2)
# Fig. 5.4 handoff
gen('fig-5-4.tex',
    [('ING', 'Ingestion', 0), ('BR', 'GCS Bronze', 3.7), ('BS', 'Historical bootstrap\\\\(Spark batch)', 7.4),
     ('PG', 'PostgreSQL\\\\slot ledger', 11.9), ('K', 'Kafka', 15.6), ('SS', 'Structured Streaming\\\\+ Gold driver', 19.3)],
    [('note', 'BS', 'PG', 'Fix watermark W; streaming is stopped'),
     ('frame', 'par', 'Bootstrap over [start, W)', 'ING', 'PG'),
     ('msg', 'BS', 'BR', 'Read frozen Bronze inventory (< W)'),
     ('msg', 'BS', 'PG', 'Commit Silver \\& Gold (natural cadence)\\\\mark slots < W HISTORICAL' + E + 'COMMITTED'),
     ('else', 'and', 'Ingestion continues for slots ≥ W'),
     ('msg', 'ING', 'BR', 'Acquire slots ≥ W into Bronze only'),
     ('end',),
     ('msg', 'BS', 'PG', 'Release canonical owner after validation'),
     ('self', 'PG', 'Create handoff record: W + per-partition Kafka end offsets', 2.9),
     ('msg', 'ING', 'K', 'Publish slots ≥ W in slot order + markers'),
     ('msg', 'SS', 'K', 'Start from the handoff offsets (never earliest); full cadence from W')],
    actor_w=2.9)
print('done')
