-- Nordland Ridge sector model: grid geometry and static properties.
-- 20 x 15 x 4 cells, one run-length group per layer.
DX
  1200*100 /

DY
  1200*100 /

DZ
  300*12 300*10 300*8 300*15 /

TOPS
  300*2000 /

PORO
  300*0.28 300*0.24 300*0.19 300*0.12 /

PERMX
  300*850 300*420 300*95 300*12 /

NTG
  1200*0.85 /

COPY
  'PERMX' 'PERMY' /
  'PERMX' 'PERMZ' /
/

MULTIPLY
  'PERMZ' 0.1 /
/

