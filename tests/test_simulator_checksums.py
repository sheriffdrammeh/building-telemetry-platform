"""The simulator's output, byte for byte, as it was before scenarios were added.

A seed that was written down must keep giving the same messages. If a checksum changes,
the simulator has changed for everyone, and not only for a new option.
"""

import hashlib

import pytest

from telemetry_sim.__main__ import main

ALL_FAULTS = (
    "--fault reboot=5x --fault silent=2x --fault duplicate=20x --fault out_of_order=21x "
    "--fault delayed=22x --fault out_of_range=23x --fault spoofed_identity=24x "
    "--fault clock_ahead=25x"
)
ALL_RATES = (
    "--fault reboot=0.02 --fault silent=0.002 --fault duplicate=0.1 "
    "--fault out_of_order=0.1 --fault delayed=0.1 --fault out_of_range=0.1 "
    "--fault spoofed_identity=0.1 --fault clock_ahead=0.1"
)

CHECKSUMS = {
    "--sensors 1 --seed 0 --duration 25": (
        "9035db709043cfa703478df5a0235866af17361b60e9e613085b287108fa7517"
    ),
    "--sensors 5 --seed 42 --duration 600": (
        "94ffb212f5443d6bf0571bdcf5cfde9492958da3ec564665d1639aeb096ca397"
    ),
    "--sensors 20 --seed 42 --duration 3600 {faults}": (
        "a1f87bd17719d91d671dd7f1ef5b4d160e1dfd4692875b594f79fcde4c28447a"
    ),
    "--sensors 20 --seed 7 --duration 3600 {rates}": (
        "69467511752b96b339e8e22915f70fd36306dababf08afdc9b134530b4e72c7b"
    ),
    "--sensors 20 --seed 7 --duration 360 --interval 1 {rates}": (
        "9757eab23339bb53ccdcaf4e482a3c02f906379efb08d3c2b810fb2cfea7c76d"
    ),
    "--sensors 50 --seed 1 --duration 86400 --interval 300 --start 2026-12-19T22:00:00Z {faults}": (
        "7bddf161077d3e4c4c7d86100247f95d2b99b51411dfebc23a34d0489d3b4ef5"
    ),
    "--sensors 200 --seed 123456 --duration 600 --fault silent=20x": (
        "5cae5f99de23f839db3524e382f1092eab50060b751bdf3d27255c850e738823"
    ),
    "--sensors 3 --seed 9 --duration 7200 --start 2026-12-21T07:00:00+01:00 --fault delayed=0.05": (
        "1b1fc06c40fecd347c5a226a521a93cfef873aba0048cdef8fe7b0ef94d948e3"
    ),
}


@pytest.mark.parametrize("arguments", CHECKSUMS)
def test_existing_output_is_unchanged(arguments, capsys):
    main(arguments.format(faults=ALL_FAULTS, rates=ALL_RATES).split())
    output = capsys.readouterr().out.encode()
    assert hashlib.sha256(output).hexdigest() == CHECKSUMS[arguments]
