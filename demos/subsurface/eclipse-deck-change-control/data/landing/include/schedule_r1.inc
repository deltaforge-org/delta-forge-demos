-- Nordland Ridge schedule, revision A: two producers and one injector.
RPTRST
  'BASIC=2' /

WELSPECS
  'B-1H'  'NORTH'   5   4  2010  'OIL'   /
  'B-2H'  'NORTH'  12   6  2010  'OIL'   /
  'C-1H'  'SOUTH'   8  11  2010  'WATER' /
/

COMPDAT
  'B-1H'   5   4  1  2  'OPEN'  1*  1*  0.216 /
  'B-2H'  12   6  1  3  'OPEN'  1*  1*  0.216 /
  'C-1H'   8  11  3  4  'OPEN'  1*  1*  0.216 /
/

WCONPROD
  'B-1H'  'OPEN'  'ORAT'  2500  4*  180 /
  'B-2H'  'OPEN'  'ORAT'  2000  4*  180 /
/

WCONINJE
  'C-1H'  'WATER'  'OPEN'  'RATE'  4000  1*  320 /
/

TSTEP
  12*30.4 /

