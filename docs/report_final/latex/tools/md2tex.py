"""Regenerate chapters/*.tex from ../FINAL_REPORT_CONCISE.md: python3 tools/md2tex.py ../FINAL_REPORT_CONCISE.md . (run from latex/)."""
import math
import re
import sys
from pathlib import Path

SRC = Path(sys.argv[1])
OUT = Path(sys.argv[2])
(OUT / 'chapters').mkdir(parents=True, exist_ok=True)

lines = SRC.read_text().splitlines()
start = next(i for i, l in enumerate(lines) if l.strip() == '## AI Tool Usage Disclosure')
lines = lines[start:]

FILES = {'ai': '00_ai_disclosure', 'exec': '00_executive_summary', 1: '01_problem', 2: '02_architecture', 3: '03_contracts_storage',
         4: '04_analytics', 5: '05_streaming', 6: '06_evaluation', 7: '07_serving_conclusion',
         'A': 'appendix_a', 'B': 'appendix_b'}

SPECIAL = {'\\': r'\textbackslash{}', '&': r'\&', '%': r'\%', '$': r'\$', '#': r'\#', '_': r'\_',
           '{': r'\{', '}': r'\}', '~': r'\textasciitilde{}', '^': r'\textasciicircum{}'}


def esc(t):
    return ''.join(SPECIAL.get(c, c) for c in t)


def code(t):
    out = []
    for c in t:
        out.append(SPECIAL.get(c, c))
        if c in '/._-=,':
            out.append(r'\allowbreak{}')
    return r'\texttt{' + ''.join(out) + '}'


def refs(t):
    t = re.sub(r'\bTable (\d+\.\d+|[AB]\.\d+)', r'Table~\\ref{tab:\1}', t)
    t = re.sub(r'\bFig\. (\d+\.\d+)', r'Fig.~\\ref{fig:\1}', t)
    t = re.sub(r'§(\d+\.\d+)', r'\\S\\ref{sec:\1}', t)
    return t


def inline(t):
    ph = []

    def keep(s):
        ph.append(s)
        return f'\x00{len(ph) - 1}\x00'
    t = re.sub(r'`([^`]+)`', lambda m: keep(code(m.group(1))), t)
    t = re.sub(r'(https?://[^\s)]+)', lambda m: keep(r'\url{' + m.group(1) + '}'), t)
    t = re.sub(r'\$\$(.+?)\$\$', lambda m: keep(r'\[' + m.group(1) + r'\]'), t)
    t = re.sub(r'\$([^$]+)\$', lambda m: keep('$' + m.group(1) + '$'), t)
    t = re.sub(r'\b\d{4}-\d\d-\d\d\b', lambda m: keep(r'\mbox{' + m.group(0) + '}'), t)
    t = esc(t)
    t = re.sub(r'\*\*(.+?)\*\*', r'\\textbf{\1}', t)
    t = re.sub(r'(?<![\w*\\])\*(?!\s)(.+?)(?<!\s)\*(?![\w*])', r'\\emph{\1}', t)
    t = refs(t)
    t = re.sub(r'"([^"]+)"', r"``\1''", t)
    for _ in range(3):
        t = re.sub(r'\x00(\d+)\x00', lambda m: ph[int(m.group(1))], t)
    return t


def split_row(row):
    row = row.strip()
    if row.startswith('|'):
        row = row[1:]
    if row.endswith('|'):
        row = row[:-1]
    cells, cur, in_code, in_math = [], '', False, False
    for c in row:
        if c == '`' and not in_math:
            in_code = not in_code
        elif c == '$' and not in_code:
            in_math = not in_math
        if c == '|' and not in_code and not in_math:
            cells.append(cur.strip())
            cur = ''
        else:
            cur += c
    cells.append(cur.strip())
    return cells


def strip_caption(line, kind):
    t = line.strip()
    assert t.startswith('*') and t.endswith('*'), line
    t = t[1:-1]
    m = re.match(r'(Table|Fig\.) ([0-9AB]+\.\d+)\. (.*)$', t)
    assert m and m.group(1) == kind, line
    return m.group(2), m.group(3)


def short(cap):
    m = re.match(r'(.+?[.!?])(\s|$)', cap)
    s = m.group(1) if m else cap
    return s.rstrip('.')


def table(rows, cap_line):
    num, cap = strip_caption(cap_line, 'Table') if cap_line else (None, None)
    head = split_row(rows[0])
    align = split_row(rows[1])
    body = [split_row(r) for r in rows[2:]]
    n = len(head)
    assert all(len(r) == n for r in body), (num, [len(r) for r in body], n)
    def plain(c):
        c = re.sub(r'\\[a-zA-Z]+', ' ', c)
        return re.sub(r'[`*${}\\]', '', c)
    def maxtok(c, bold=False):
        c = re.sub(r'(\d{4})-(\d\d)-(\d\d)', r'\1_\2_\3', c)
        codes = re.findall(r'`([^`]+)`', c)
        rest = re.sub(r'`[^`]+`', ' ', c)
        toks = [t for x in codes for t in re.split(r'[\s/._=,\-]+', x)]
        toks = [len(t) * 1.15 for t in toks] + [len(t) for t in re.split(r'[\s\-]+', plain(rest))]
        return max(toks + [1]) * (1.12 if bold else 1.0)
    LW = 15.5
    total_chars = sum(len(plain(c)) for r in body for c in r)
    options = [(r'\small', 0.175, 4), (r'\footnotesize', 0.155, 4), (r'\footnotesize', 0.155, 2.5),
               (r'\scriptsize', 0.135, 2.5), (r'\scriptsize', 0.135, 1.5)]
    if n >= 6 or total_chars > 2200:
        options = options[1:]
    for size, cw, sep in options:
        avail = LW - n * 2 * sep * 0.03515
        mins = [max(max(maxtok(r[j]) for r in body), maxtok(head[j], True)) * cw + 0.08 for j in range(n)]
        if sum(mins) <= avail:
            break
    rest = max(avail - sum(mins), 0)
    soft = [math.sqrt(max(sum(len(plain(r[j])) for r in body) / len(body), 4)) for j in range(n)]
    widths = [mins[j] + rest * soft[j] / sum(soft) for j in range(n)]
    ws = [w * n / sum(widths) for w in widths]
    if num == '4.1':  # long unbreakable formulas in the definition column
        ws = [0.66, 1.50, 0.84]
    specs = []
    for j, a in enumerate(align):
        a = a.strip()
        just = r'\raggedleft' if a.endswith(':') and not a.startswith(':') else (r'\centering' if a.startswith(':') and a.endswith(':') else r'\raggedright')
        specs.append(r'>{\hsize=%.3f\hsize\linewidth=\hsize%s\arraybackslash}X' % (ws[j], just))
    hdr = ' & '.join(r'\bfseries ' + inline(h) if h else '' for h in head) + r' \\'
    out = ['', '{' + size + r'\setlength{\tabcolsep}{%.1fpt}' % sep + r'\renewcommand{\arraystretch}{1.15}',
           r'\begin{xltabular}{\linewidth}{@{}' + ''.join(specs) + '@{}}',
           (r'\caption[' + inline(short(cap)) + ']{' + inline(cap) + r'}\label{tab:' + num + r'}\\') if cap else '',
           r'\toprule', hdr, r'\midrule', r'\endfirsthead',
           (r'\multicolumn{%d}{@{}l}{\footnotesize\emph{Table~\thetable\ (continued)}}\\' % n) if cap else (r'\multicolumn{%d}{@{}l}{\footnotesize\emph{(continued)}}\\' % n),
           r'\toprule', hdr, r'\midrule', r'\endhead',
           r'\midrule', r'\multicolumn{%d}{r@{}}{\footnotesize\emph{continued on next page}}\\' % n, r'\endfoot',
           r'\bottomrule', r'\endlastfoot']
    out = out[:2] + [x for x in out[2:] if x != '']
    for r in body:
        out.append(' & '.join(inline(c) for c in r) + r' \\')
    out += [r'\end{xltabular}', '}', '']
    return out


def figure(num, cap):
    f = 'figures/fig-' + num.replace('.', '-') + '.tex'
    return ['', r'\begin{figure}[htbp]', r'\centering',
            r'\begin{adjustbox}{max width=\linewidth, max totalheight=0.78\textheight}',
            r'\input{' + f + '}', r'\end{adjustbox}',
            r'\caption[' + inline(short(cap)) + ']{' + inline(cap) + r'}\label{fig:' + num + '}',
            r'\end{figure}', '']


def image(num, cap):
    a, b = 'figures/fig-7-2-grafana-9day-demo.png', 'figures/fig-8-2-grafana.png'
    inc = r'\includegraphics[width=\linewidth,height=0.42\textheight,keepaspectratio]{%s}'
    return ['', r'\begin{figure}[htbp]', r'\centering',
            r'\IfFileExists{%s}{%s}{\IfFileExists{%s}{%s}{\placeholderbox{Screenshot pending: save the Grafana capture as \texttt{%s}}}}'
            % (a, inc % a, b, inc % b, esc(a)),
            r'\caption[' + inline(short(cap)) + ']{' + inline(cap) + r'}\label{fig:' + num + '}',
            r'\end{figure}', '']


LIST_RE = re.compile(r'^(\s*)([-*]|\d+\.)\s+(.*)$')
files = {}
cur = None
i = 0
para = []
list_stack = []  # (indent, env)


def flush_para():
    global para
    if para:
        text = ' '.join(p.strip() for p in para)
        if text.startswith('**In plain terms'):
            files[cur] += ['', r'\begin{plainterms}', inline(text), r'\end{plainterms}', '']
        else:
            files[cur] += ['', inline(text), '']
        para = []


def close_lists(to_indent=-1):
    while list_stack and list_stack[-1][0] > to_indent:
        files[cur].append(r'\end{%s}' % list_stack.pop()[1])


def close_all():
    flush_para()
    close_lists(-1)


while i < len(lines):
    l = lines[i]
    s = l.strip()
    m_ch = re.match(r'^# Chapter (\d+)\. (.*)$', l)
    m_app = re.match(r'^## Appendix ([AB])\. (.*)$', l)
    if l.strip() == '## AI Tool Usage Disclosure':
        cur = 'ai'
        files[cur] = [r'\chapter*{AI Tool Usage Disclosure}', r'\addcontentsline{toc}{chapter}{AI Tool Usage Disclosure}',
                      r'\markboth{AI Tool Usage Disclosure}{AI Tool Usage Disclosure}', r'\label{ch:ai}']
        i += 1
        continue
    if l.strip() == '## Executive Summary':
        close_all()
        cur = 'exec'
        files[cur] = [r'\chapter*{Executive Summary}', r'\addcontentsline{toc}{chapter}{Executive Summary}',
                      r'\markboth{Executive Summary}{Executive Summary}', r'\label{ch:exec}']
        i += 1
        continue
    if m_ch:
        close_all()
        cur = int(m_ch.group(1))
        files[cur] = [r'\chapter{' + inline(m_ch.group(2)) + r'}\label{ch:' + m_ch.group(1) + '}']
        i += 1
        continue
    if m_app:
        close_all()
        cur = m_app.group(1)
        files[cur] = [r'\chapter{' + inline(m_app.group(2)) + r'}\label{app:' + cur + '}']
        i += 1
        continue
    if s == '# Appendices' or s == '---':
        close_all()
        i += 1
        continue
    m_sec = re.match(r'^## (\d+\.\d+) (.*)$', l)
    if m_sec:
        close_all()
        files[cur].append('')
        files[cur].append(r'\section{' + inline(m_sec.group(2)) + r'}\label{sec:' + m_sec.group(1) + '}')
        i += 1
        continue
    if l.startswith('### '):
        close_all()
        files[cur] += ['', r'\subsection*{' + inline(l[4:]) + '}']
        i += 1
        continue
    if s.startswith('```mermaid'):
        close_all()
        j = i + 1
        while not lines[j].startswith('```'):
            j += 1
        k = j + 1
        while not lines[k].strip():
            k += 1
        num, cap = strip_caption(lines[k], 'Fig.')
        files[cur] += figure(num, cap)
        i = k + 1
        continue
    if s.startswith('!['):
        close_all()
        k = i + 1
        while not lines[k].strip():
            k += 1
        num, cap = strip_caption(lines[k], 'Fig.')
        files[cur] += image(num, cap)
        i = k + 1
        continue
    if s.startswith('|'):
        close_all()
        rows = []
        while i < len(lines) and lines[i].strip().startswith('|'):
            rows.append(lines[i])
            i += 1
        k = i
        while not lines[k].strip():
            k += 1
        if lines[k].strip().startswith('*Table '):
            files[cur] += table(rows, lines[k])
            i = k + 1
        else:
            files[cur] += table(rows, None)
        continue
    if s.startswith('$$') and s.endswith('$$') and len(s) > 4:
        close_all()
        files[cur] += ['', r'\[', s[2:-2].strip(), r'\]', '']
        i += 1
        continue
    if not s:
        flush_para()
        # a blank line inside a list keeps the list only if the next line continues it
        j = i + 1
        while j < len(lines) and not lines[j].strip():
            j += 1
        if list_stack and (j >= len(lines) or not LIST_RE.match(lines[j])):
            close_lists(-1)
        i += 1
        continue
    m = LIST_RE.match(l)
    if m:
        flush_para()
        indent = len(m.group(1))
        env = 'enumerate' if m.group(2)[0].isdigit() else 'itemize'
        while list_stack and list_stack[-1][0] > indent:
            files[cur].append(r'\end{%s}' % list_stack.pop()[1])
        if list_stack and list_stack[-1][0] == indent and list_stack[-1][1] != env:
            files[cur].append(r'\end{%s}' % list_stack.pop()[1])
        if not list_stack or list_stack[-1][0] < indent:
            list_stack.append((indent, env))
            files[cur].append(r'\begin{%s}' % env)
        files[cur].append(r'\item ' + inline(m.group(3)))
        i += 1
        continue
    if list_stack and l.startswith(' '):
        files[cur][-1] += ' ' + inline(s)
        i += 1
        continue
    close_lists(-1)
    para.append(l)
    i += 1
close_all()

for key, body in files.items():
    text = '\n'.join(body)
    text = re.sub(r'\n{3,}', '\n\n', text).strip() + '\n'
    (OUT / 'chapters' / (FILES[key] + '.tex')).write_text('% Generated from FINAL_REPORT_CONCISE.md; edit the Markdown or this file consistently.\n' + text)
    print(FILES[key], len(body))
