"""Write a property model as RESQML with resqpy, an independent library (bp), in an .epc and its HDF5.

    pip install resqpy
    python generate_data.py

The model is invented.
"""
import os

import numpy as np
import resqpy.crs
import resqpy.grid
import resqpy.model
import resqpy.property
import resqpy.surface

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data', 'handover')
NK, NJ, NI = 4, 6, 10


def cells():
    k, j, i = np.meshgrid(np.arange(NK), np.arange(NJ), np.arange(NI), indexing='ij')
    poro = np.round(0.12 + 0.02 * k + 0.004 * i - 0.003 * j, 4)
    perm = np.round(10.0 ** (1.2 + 9.0 * poro), 3)
    facies = ((i + 2 * j + 3 * k) % 4).astype(np.int32)
    net = np.where(poro > 0.15, 1.0, 0.0)
    poro[1, 2, 3] = np.nan
    return poro, perm, facies, net


def main():
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, 'skarvtind_sector.epc')
    for p in (path, path[:-4] + '.h5'):
        if os.path.exists(p):
            os.remove(p)
    model = resqpy.model.new_model(path, quiet=True)
    crs = resqpy.crs.Crs(model, title='UTM 31', epsg_code='32631', z_inc_down=True)
    crs.create_xml()
    grid = resqpy.grid.RegularGrid(model, extent_kji=(NK, NJ, NI), dxyz=(50.0, 50.0, 4.0), origin=(452000.0, 6570000.0, 2120.0),
                                   crs_uuid=crs.uuid, title='Skarvtind sector', set_points_cached=False)
    grid.create_xml(add_cell_length_properties=False)
    poro, perm, facies, net = cells()
    for array, name, kind, discrete, uom in [
            (poro, 'PORO', 'porosity', False, 'm3/m3'), (perm, 'PERMX', 'permeability rock', False, 'mD'),
            (facies, 'FACIES', 'facies', True, None), (net, 'NTG', 'net to gross ratio', False, 'm3/m3')]:
        resqpy.property.Property.from_array(model, array, source_info='demo', keyword=name, support_uuid=grid.uuid,
                                            property_kind=kind, indexable_element='cells', discrete=discrete, uom=uom,
                                            null_value=-1 if discrete else None)
    # Where the wells found the top: a point set, whose coordinates are in the HDF5.
    n = np.arange(14)
    picks = np.stack([452020.0 + 35.0 * n, 6570010.0 + 20.0 * (n % 5), 2119.5 + 0.25 * (n % 7)], axis=1)
    points = resqpy.surface.PointSet(model, points_array=picks, crs_uuid=crs.uuid, title='Top picks')
    points.write_hdf5()
    points.create_xml()
    model.store_epc(quiet=True)
    for n in sorted(os.listdir(OUT)):
        print(n, os.path.getsize(os.path.join(OUT, n)))


main()
