"""Build hook para gerar a extensao Cython _blast_native."""

from __future__ import annotations

import os

from setuptools import Extension, setup

USE_CYTHON = os.environ.get("CLIMASUS_NO_CYTHON") != "1"

extensions = []
if USE_CYTHON:
    try:
        from Cython.Build import cythonize

        extensions = cythonize(
            [
                Extension(
                    "climasus_readdbc._blast_native",
                    ["src/climasus_readdbc/_blast_native.pyx"],
                    optional=True,
                )
            ],
            compiler_directives={
                "language_level": "3",
                "boundscheck": False,
                "wraparound": False,
                "cdivision": True,
                "initializedcheck": False,
            },
        )
    except ImportError:
        pass

setup(ext_modules=extensions)
