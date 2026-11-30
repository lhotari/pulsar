#!/usr/bin/env python3
"""Item 2: list state-like fields of given classes at HEAD (flags, futures-as-state, enum states, locks)."""
import os, re, subprocess, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import javalib
REPO = '<repo>'
files = subprocess.run(['/usr/bin/git', '-C', REPO, 'ls-files', '*.java'], capture_output=True, text=True).stdout.split()
STATE_NAME = re.compile(r'(?i)(clos|fenc|delet|migrat|terminat|transferr|pending|inprogress|progress|started|stopp|shutdown|ready|initial|connect|paus|block|running|scheduled|active|disabl|enabl|state|status|phase|recover|creat|trim|rollover|reset|seek|duringseek|expire|unload|writable|readonly)')
for cls in sys.argv[1:]:
    p = [f for f in files if f.endswith('/' + cls + '.java') and '/src/main/' in f][0]
    text = open(os.path.join(REPO, p)).read()
    m, fl, (nc, ncs, cm) = javalib.metrics(text)
    cat = {'bool': [], 'abool': [], 'cf': [], 'enum_state': [], 'lock': [], 'updater': [], 'other_state': []}
    for d, mods, typ, name, line in fl:
        final = 'final' in mods
        tag = '%s:%d%s%s' % (name, line, '(v)' if 'volatile' in mods else '', '' if d == 1 else '[nested]')
        if re.match(r'(boolean|Boolean)\b', typ) and not final: cat['bool'].append(tag)
        elif re.match(r'AtomicBoolean\b', typ): cat['abool'].append(tag)
        elif 'CompletableFuture' in typ and (not final or 'AtomicReference' in typ): cat['cf'].append(tag)
        elif 'FieldUpdater' in typ: cat['updater'].append(tag)
        elif javalib.LOCKTYPE.search(typ) or (typ == 'Object' and re.search(r'(?i)lock|mutex|monitor', name)): cat['lock'].append(tag)
        elif re.search(r'(?i)\b\w*(State|Status|Phase)\b', typ) and 'static' not in mods: cat['enum_state'].append(tag + '<' + typ + '>')
        elif not final and STATE_NAME.search(name) and re.match(r'(int|long|Throwable|String|ScheduledFuture|Timeout|Future|Optional)', typ): cat['other_state'].append(tag)
    sync_this = len(re.findall(r'synchronized\s*\(\s*this\s*\)', ncs))
    sync_other = sorted(set(re.findall(r'synchronized\s*\(\s*([\w.()]+)\s*\)', ncs)) - {'this'})
    sync_m = len(re.findall(r'\bsynchronized\s+[\w<>\[\], ?.]+\s+\w+\s*\(', ncs))
    enums = re.findall(r'\benum\s+(\w+)', ncs)
    print('## %s (%s) loc=%d' % (cls, p, m['loc']))
    for k, v in cat.items():
        print('  %-11s %2d  %s' % (k, len(v), ', '.join(v)))
    print('  sync methods=%d  sync(this)=%d  sync(other)=%s  nested enums=%s' % (sync_m, sync_this, sync_other, enums))
    flags = len(cat['bool']) + len(cat['abool'])
    print('  FLAGS(bool+AtomicBoolean)=%d  futures-as-state=%d  locks(monitors incl this)=%d' % (flags, len(cat['cf']), len(cat['lock']) + len(sync_other) + (1 if sync_this or sync_m else 0)))
