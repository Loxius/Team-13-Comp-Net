# Tasks 4 & 6: reliability + logging
Python 3.10+, standard library only (no installs).
    python3 -m unittest discover -s tests -v   # 15 unit tests
    python3 sim_demo.py                        # loss simulation, writes results/*.jsonl
    python3 eventlog.py results/*.jsonl        # summary metrics as JSON