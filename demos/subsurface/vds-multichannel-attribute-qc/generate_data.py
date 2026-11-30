"""Write an attribute volume of three channels and a prestack volume with OpenVDS, the reference
implementation of the format.

    pip install openvds numpy
    python generate_data.py

The survey is invented.
"""
import os

import numpy as np
import openvds

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data')
C = openvds.VolumeDataChannelDescriptor


def channel(name, kind, no_value=None, per_trace=0, low=-100.0, high=100.0):
    args = dict(format=getattr(openvds.VolumeDataFormat, 'Format_' + kind),
                components=openvds.VolumeDataComponents.Components_1, name=name, unit='', valueRangeMin=low,
                valueRangeMax=high,
                mapping=openvds.VolumeDataMapping.PerTrace if per_trace else openvds.VolumeDataMapping.Direct,
                mappedValueCount=per_trace or 1, flags=C.Flags.DiscreteData if per_trace else C.Flags.Default,
                integerScale=1.0, integerOffset=0.0)
    if no_value is not None:
        args['noValue'] = no_value
    return C(**args)


def write(path, axes, channels, arrays, brick=32):
    """Arrays are indexed slowest axis first, as numpy has them."""
    if os.path.exists(path):
        os.remove(path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    L = openvds.VolumeDataLayoutDescriptor
    layout = L(getattr(L.BrickSize, 'BrickSize_%d' % brick), 0, 0, 4, L.LODLevels.LODLevels_None, L.Options.Options_None)
    handle = openvds.create(path.replace(os.sep, '/'), '', layout, [openvds.VolumeDataAxisDescriptor(*a) for a in axes],
                            channels, openvds.MetadataContainer(), openvds.CompressionMethod.Zip, 0.0)
    manager = openvds.getAccessManager(handle)
    for index, array in enumerate(arrays):
        accessor = manager.createVolumeDataPageAccessor(
            openvds.DimensionsND.Dimensions_012, 0, index, 100, openvds.IVolumeDataAccessManager.AccessMode.AccessMode_Create)
        for chunk in range(accessor.getChunkCount()):
            page = accessor.createPage(chunk)
            buffer = np.array(page.getWritableBuffer(), copy=False)
            low, high = page.getMinMax()
            buffer[...] = array[tuple(slice(low[d], high[d]) for d in reversed(range(len(axes))))]
            page.release()
        accessor.commit()
    openvds.close(handle)
    print(os.path.basename(path), os.path.getsize(path))


def main():
    inlines, crosslines, samples = 24, 30, 50
    i, x, k = np.meshgrid(np.arange(inlines), np.arange(crosslines), np.arange(samples), indexing='ij')
    amplitude = np.round(40.0 * np.sin((k - 0.4 * i - 0.2 * x) / 4.0) * np.exp(-k / 60.0), 3).astype(np.float32)
    fold = (12 + (i + x) % 13 + (k // 25)).astype(np.uint8)
    live = np.ones((inlines, crosslines, 1), np.uint8)
    # A platform undershoot: six inlines by eight crosslines with no data.
    live[10:16, 12:20, :] = 0
    amplitude[10:16, 12:20, :] = -999.0
    fold[10:16, 12:20, :] = 0
    axes = [(samples, 'Sample', 'ms', 1600.0, 1796.0), (crosslines, 'Crossline', 'unitless', 2000.0, 2058.0),
            (inlines, 'Inline', 'unitless', 1100.0, 1123.0)]
    write(os.path.join(OUT, 'stack', '2026-07-02_hild_stack.vds'), axes,
          [channel('Amplitude', 'R32', no_value=-999.0), channel('Fold', 'U8', low=0.0, high=60.0),
           channel('Live', 'U8', per_trace=1, low=0.0, high=1.0)], [amplitude, fold, live])

    # Gathers: four offsets at each place of a corner of the survey.
    offsets = 4
    ii, xx, oo, kk = np.meshgrid(np.arange(10), np.arange(8), np.arange(offsets), np.arange(40), indexing='ij')
    gathers = np.round(30.0 * np.cos((kk - 0.3 * ii - 0.15 * xx - 0.9 * oo) / 3.0) * (1 - 0.12 * oo), 3).astype(np.float32)
    write(os.path.join(OUT, 'gathers', '2026-07-03_hild_gathers.vds'),
          [(40, 'Sample', 'ms', 1600.0, 1756.0), (offsets, 'Offset', 'm', 200.0, 1100.0),
           (8, 'Crossline', 'unitless', 2000.0, 2014.0), (10, 'Inline', 'unitless', 1100.0, 1109.0)],
          [channel('Amplitude', 'R32')], [gathers])


main()
