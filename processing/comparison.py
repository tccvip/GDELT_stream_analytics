"""Approved numeric tolerance and explicitly declared operational exclusions."""
ATOL=1e-10
RTOL=1e-9
TOLERANCE_STATUS='approved by owner in Phase 3 implementation conversation, 2026-11-22'
GOLD_EXCLUSIONS={'generation_id':'execution-specific immutable generation identity'}
SILVER_EXCLUSIONS={}  # Shared frozen batch timestamp makes even ingested_at comparable.


def compare(actual,expected,excluded=None):
    """Full multiset equality with tolerant float matching, preserving null and multiplicity."""
    import math
    from collections import defaultdict
    from storage.local import dumps
    excluded=excluded or {}
    if actual.schema!=expected.schema:raise AssertionError('Comparison schemas differ')
    columns=[f for f in actual.schema.fields if f.name not in excluded]
    floats=[f.name for f in columns if f.dataType.typeName() in ('double','float')]
    exact=[f.name for f in columns if f.name not in floats]
    # Validation only: retain bounded result groups, never raw input on the compute driver.
    def groups(frame):
        result=defaultdict(list)
        for row in frame.select(*[f.name for f in columns]).toLocalIterator():
            value=row.asDict();result[dumps({k:value[k] for k in exact})].append([value[k] for k in floats])
        return result
    left,right=groups(actual),groups(expected)
    if left.keys()!=right.keys():raise AssertionError('Exact fields/dimensions differ')
    def equal(a,b):
        return all((x is None and y is None) or (x is not None and y is not None and
                   math.isfinite(x) and math.isfinite(y) and abs(x-y)<=ATOL+RTOL*abs(y)) for x,y in zip(a,b))
    for key,values in left.items():
        remaining=list(right[key])
        for value in values:
            match=next((n for n,other in enumerate(remaining) if equal(value,other)),None)
            if match is None:raise AssertionError('Float/multiplicity mismatch for '+key[:200])
            remaining.pop(match)
        if remaining:raise AssertionError('Missing reference rows')
    return {'rows':sum(map(len,left.values())),'atol':ATOL,'rtol':RTOL,'excluded':excluded}
