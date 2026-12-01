"""Write one amplitude cube with each of the compression methods of OpenVDS, the reference implementation of
the format, and at three tolerances.

    pip install openvds numpy
    python generate_data.py

The survey is invented.
"""
import os

import numpy as np
import openvds

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data')
M = openvds.CompressionMethod
INLINES, CROSSLINES, SAMPLES = 40, 36, 64


def write(path, array, kind, method, tolerance, low, high):
    """The array is indexed slowest axis first, as numpy has it."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    if os.path.exists(path):
        os.remove(path)
    C, L = openvds.VolumeDataChannelDescriptor, openvds.VolumeDataLayoutDescriptor
    channel = C(format=getattr(openvds.VolumeDataFormat, 'Format_' + kind), components=openvds.VolumeDataComponents.Components_1,
                name='Amplitude' if kind == 'R32' else 'Fold', unit='', valueRangeMin=low, valueRangeMax=high,
                mapping=openvds.VolumeDataMapping.Direct, mappedValueCount=1, flags=C.Flags.Default, integerScale=1.0,
                integerOffset=0.0)
    layout = L(L.BrickSize.BrickSize_32, 0, 0, 4, L.LODLevels.LODLevels_None, L.Options.Options_None)
    axes = [(SAMPLES, 'Sample', 'ms', 2000.0, 2252.0), (CROSSLINES, 'Crossline', 'unitless', 3000.0, 3070.0),
            (INLINES, 'Inline', 'unitless', 500.0, 539.0)]
    handle = openvds.create(path.replace(os.sep, '/'), '', layout, [openvds.VolumeDataAxisDescriptor(*a) for a in axes],
                            [channel], openvds.MetadataContainer(), method, tolerance)
    accessor = openvds.getAccessManager(handle).createVolumeDataPageAccessor(
        openvds.DimensionsND.Dimensions_012, 0, 0, 100, openvds.IVolumeDataAccessManager.AccessMode.AccessMode_Create)
    for chunk in range(accessor.getChunkCount()):
        page = accessor.createPage(chunk)
        buffer = np.array(page.getWritableBuffer(), copy=False)
        lows, highs = page.getMinMax()
        buffer[...] = array[tuple(slice(lows[d], highs[d]) for d in reversed(range(3)))]
        page.release()
    accessor.commit()
    openvds.close(handle)
    print(os.path.basename(path), os.path.getsize(path))


def main():
    i, x, k = np.meshgrid(np.arange(INLINES), np.arange(CROSSLINES), np.arange(SAMPLES), indexing='ij')
    cube = 45.0 * np.sin((k - 0.35 * i - 0.2 * x) / 3.5) * np.exp(-k / 70.0)
    # A bright spot, and the noise of an acquisition, which is what a tolerance takes away.
    cube += 40.0 * np.exp(-(((i - 22) / 5.0) ** 2 + ((x - 15) / 6.0) ** 2 + ((k - 34) / 2.5) ** 2))
    cube += np.random.default_rng(7).normal(0.0, 1.5, cube.shape)
    cube = np.clip(cube, -99.0, 99.0).astype(np.float32)
    for name, method, tolerance in [('none', M.Zip, 0.0), ('wavelet_01', M.Wavelet, 1.0), ('wavelet_04', M.Wavelet, 4.0),
                                    ('wavelet_16', M.Wavelet, 16.0), ('normalized_04', M.WaveletNormalizeBlock, 4.0),
                                    ('lossless', M.WaveletLossless, 4.0), ('normalized_lossless', M.WaveletNormalizeBlockLossless, 4.0)]:
        write(os.path.join(OUT, 'cube', 'tampen_%s.vds' % name), cube, 'R32', method, tolerance, -100.0, 100.0)
    fold = (300 + 7 * ((i + 2 * x) % 41) + k // 8).astype(np.uint16)
    write(os.path.join(OUT, 'fold', 'tampen_fold_zip.vds'), fold, 'U16', M.Zip, 0.0, 0.0, 1000.0)
    write(os.path.join(OUT, 'fold', 'tampen_fold_lossless.vds'), fold, 'U16', M.WaveletLossless, 1.0, 0.0, 1000.0)


main()
