"""Make the bin grid whose header is wrong out of the one whose header is right.

    python generate_data.py

The post-plot, the raw positioning and the bin grid are those of p111-4d-source-repeatability,
p2nav-raw-positioning-qc and bingrid-3d-survey-grid-audit, unchanged. The survey is invented. In the copy
the two coordinate reference systems have each other's type, so that the header calls the map the bin grid.
"""
import os

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, 'data')
BIN, MAP = b',6,engineering,', b',1,projected,'


def main():
    with open(os.path.join(DATA, 'grid', '2026-07-06_hild_west_3d_acquisition.p611'), 'rb') as f:
        body = f.read()
    assert body.count(BIN) == body.count(MAP) == 1
    body = body.replace(BIN, b',#,').replace(MAP, BIN).replace(b',#,', MAP)
    os.makedirs(os.path.join(DATA, 'wrong_header'), exist_ok=True)
    with open(os.path.join(DATA, 'wrong_header', '2026-07-08_hild_west_3d_reissued.p611'), 'wb') as f:
        f.write(body)
    print(len(body))


main()
