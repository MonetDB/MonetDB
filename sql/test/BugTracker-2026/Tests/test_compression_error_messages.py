


import os
import shlex
import subprocess
import sys

TMPDIR = os.environ['TSTTRGDIR']

def log(*message):
    print(f'#', ' '.join(message), file=sys.stderr)



def verify_streamcat_error(filename, expected_error):
    """If a compression algorithm encounters an error,
    the error must be shown"""

    data = b'banana\n'
    full_path = os.path.join(TMPDIR, filename)
    log(f'writing {data!r} to {full_path}')
    with open(full_path, 'wb') as f:
        f.write(data)   # not accepted by any of our compression algos
    cmd = ['streamcat', 'read', full_path, 'rstream' ]
    log('running command: ', shlex.join(cmd))
    proc = subprocess.run(
        cmd,
        stderr=subprocess.PIPE, stdout=subprocess.PIPE,
        timeout=1.0)
    log(f'command finished, wrote {len(proc.stdout)} bytes to stdout')
    log(f'stderr: {proc.stderr!r}')
    if expected_error in proc.stderr:
        log(f'Found {expected_error!r} as expected')
    else:
        exit(f'Could not find expected {expected_error!r} in stderr')
    os.remove(full_path)
