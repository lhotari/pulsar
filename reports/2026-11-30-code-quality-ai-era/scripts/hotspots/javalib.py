"""Light-weight Java source analysis helpers (regex based, no parser).

strip(text) -> (nc, ncs, comments)
  nc  : comments blanked (newlines kept), strings kept
  ncs : comments blanked and string/char literal contents blanked
  comments : list of (kind, text) where kind in {'line','block','javadoc','license'}
"""
import re

TOK = re.compile(
    r'"""(?:\\.|[^\\])*?"""'          # text block
    r'|"(?:\\.|[^"\\\n])*"'           # string
    r"|'(?:\\.|[^'\\\n])*'"           # char
    r'|//[^\n]*'                       # line comment
    r'|/\*.*?\*/',                     # block comment
    re.S)


def _blank(s):
    return re.sub(r'[^\n]', ' ', s)


def strip(text):
    comments = []
    nc_parts = []
    ncs_parts = []
    pos = 0
    first = True
    for m in TOK.finditer(text):
        s = m.group(0)
        nc_parts.append(text[pos:m.start()])
        ncs_parts.append(text[pos:m.start()])
        if s.startswith('//'):
            comments.append(('line', s, m.start()))
            b = _blank(s)
            nc_parts.append(b)
            ncs_parts.append(b)
        elif s.startswith('/*'):
            if first and 'Licensed to the Apache Software Foundation' in s:
                kind = 'license'
            elif s.startswith('/**'):
                kind = 'javadoc'
            else:
                kind = 'block'
            comments.append((kind, s, m.start()))
            b = _blank(s)
            nc_parts.append(b)
            ncs_parts.append(b)
        else:
            nc_parts.append(s)
            if s.startswith('"""'):
                ncs_parts.append('""' + '\n' * s.count('\n'))
            elif s.startswith('"'):
                ncs_parts.append('""')
            else:
                ncs_parts.append("' '")
        first = False
        pos = m.end()
    nc_parts.append(text[pos:])
    ncs_parts.append(text[pos:])
    return ''.join(nc_parts), ''.join(ncs_parts), comments


BRANCH = re.compile(r'\b(?:if|for|while|case|catch)\b|&&|\|\||\?(?!\s*[>,)\]]|\s+extends\b|\s+super\b)')
ANNOT = re.compile(r'@\w+(?:\.\w+)*(?:\s*\((?:[^()]|\([^()]*\))*\))?')
TYPEKW = re.compile(r'\b(class|interface|enum|record)\s+(\w+)')
SPLIT = re.compile(r'[{};]')
LOCKTYPE = re.compile(r'\b(?:ReentrantLock|ReentrantReadWriteLock|StampedLock|ReadWriteLock|Lock|Semaphore)\b')
KEYWORDS = {'if', 'for', 'while', 'switch', 'catch', 'synchronized', 'return', 'new', 'try', 'else', 'do'}


def structure(ncs):
    """Return dict with member statistics. Works on comment+string stripped text."""
    stack = []  # entries: [kind, typekind, enum_consts_done]
    members = []  # (depth_of_types, kind('field'|'method'|'type'), header, pos)
    buf = []
    maxdepth = 0
    pos = 0
    pending_field = False  # inside initializer block of a field at type depth
    for m in SPLIT.finditer(ncs):
        ch = m.group(0)
        seg = ncs[pos:m.start()]
        pos = m.end()
        top = stack[-1] if stack else None
        in_type = (top is None) or (top[0] == 'type')
        if in_type:
            buf.append(seg)
            header = ''.join(buf)
            hclean = ANNOT.sub(' ', header).strip()
            if ch == '{':
                tm = TYPEKW.search(hclean)
                eq = hclean.find('=')
                par = hclean.find('(')
                if tm and (eq < 0 or tm.start() < eq) and (par < 0 or tm.start() < par):
                    stack.append(['type', tm.group(1), False, tm.group(2)])
                    members.append((len([s for s in stack if s[0] == 'type']) - 1, 'type', hclean, m.start()))
                    buf = []
                elif top is not None and top[1] == 'enum' and not top[2]:
                    # enum constant body
                    stack.append(['other', None, False, None])
                    buf.append('{')
                elif par >= 0 and (eq < 0 or par < eq) and top is not None:
                    stack.append(['method', None, False, None])
                    members.append((len([s for s in stack if s[0] == 'type']), 'method', hclean, m.start()))
                    buf = []
                elif top is not None and hclean in ('', 'static'):
                    stack.append(['init', None, False, None])
                    buf = []
                else:
                    stack.append(['other', None, False, None])
                    buf.append('{')
            elif ch == ';':
                if top is not None and top[1] == 'enum' and not top[2]:
                    top[2] = True
                    buf = []
                elif hclean:
                    eq = hclean.find('=')
                    par = hclean.find('(')
                    if par >= 0 and (eq < 0 or par < eq):
                        if top is not None:
                            members.append((len([s for s in stack if s[0] == 'type']), 'method', hclean, m.start()))
                    elif top is not None and not re.match(r'(import|package)\b', hclean):
                        members.append((len([s for s in stack if s[0] == 'type']), 'field', hclean, m.start()))
                    buf = []
                else:
                    buf = []
            else:  # '}'
                if stack:
                    stack.pop()
                buf = []
        else:
            if ch == '{':
                stack.append(['other', None, False, None])
            elif ch == '}':
                if stack:
                    stack.pop()
                # if we returned to a type body while a field initializer was open, keep buffer
                ntop = stack[-1] if stack else None
                if ntop is None or ntop[0] == 'type':
                    if buf:
                        buf.append('}')
        if len(stack) > maxdepth:
            maxdepth = len(stack)
    return members, maxdepth


FIELD_NAME = re.compile(r'(\w+)\s*(?:\[\s*\])*\s*(?:=|$)')


def field_info(header):
    decl = header.split('=', 1)[0].strip()
    toks = decl.split()
    mods = set(t for t in toks if t in ('public', 'private', 'protected', 'static', 'final', 'volatile', 'transient'))
    nm = FIELD_NAME.search(decl)
    name = nm.group(1) if nm else '?'
    typ = ' '.join(t for t in toks if t not in mods)
    typ = typ[: typ.rfind(name)].strip() if name in typ else typ
    return mods, typ, name


def metrics(text):
    nc, ncs, comments = strip(text)
    members, maxdepth = structure(ncs)
    out = {}
    out['loc'] = text.count('\n') + (0 if text.endswith('\n') else 1)
    out['code_lines'] = sum(1 for ln in nc.split('\n') if ln.strip())
    out['branches'] = len(BRANCH.findall(ncs))
    out['maxdepth'] = maxdepth
    out['methods'] = sum(1 for d, k, h, p in members if k == 'method')
    out['types'] = sum(1 for d, k, h, p in members if k == 'type')
    f = dict(fields=0, fields_top=0, const=0, final_inst=0, mutable=0, mutable_top=0, volatile=0, bool_mutable=0,
             atomic_bool=0, updaters=0, locks=0, cf_fields=0, cf_mutable=0)
    flist = []
    for d, k, h, p in members:
        if k != 'field':
            continue
        mods, typ, name = field_info(h)
        if not typ or not re.match(r'[\w<]', typ):
            continue
        f['fields'] += 1
        top = d == 1
        if top:
            f['fields_top'] += 1
        isfinal = 'final' in mods
        if 'static' in mods and isfinal:
            f['const'] += 1
        elif isfinal:
            f['final_inst'] += 1
        else:
            f['mutable'] += 1
            if top:
                f['mutable_top'] += 1
        if 'volatile' in mods:
            f['volatile'] += 1
        if re.match(r'(boolean|Boolean)\b', typ) and not isfinal:
            f['bool_mutable'] += 1
        if re.match(r'AtomicBoolean\b', typ):
            f['atomic_bool'] += 1
        if 'FieldUpdater' in typ:
            f['updaters'] += 1
        if LOCKTYPE.search(typ):
            f['locks'] += 1
        if 'CompletableFuture' in typ:
            f['cf_fields'] += 1
            if not isfinal:
                f['cf_mutable'] += 1
        flist.append((d, sorted(mods), typ, name, ncs.count('\n', 0, p) + 1))
    out.update(f)
    out['synchronized'] = len(re.findall(r'\bsynchronized\b', ncs))
    return out, flist, (nc, ncs, comments)


def srcset(path):
    """main / test classification of a java path."""
    top = path.split('/', 1)[0]
    if '/src/test/' in path or top in ('tests', 'testmocks', 'microbench', 'buildtools', 'pulsar-client-tools-test'):
        return 'test'
    if '/src/main/' in path:
        return 'main'
    return 'other'
