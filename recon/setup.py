from setuptools import Extension, setup

setup(
    name="recon_native",
    version="1.0",
    description="Native broadcast-drill reconciliation engine",
    ext_modules=[
        Extension(
            "recon_native",
            sources=["recon_native.c"],
            extra_compile_args=["-O2", "-march=native", "-Wall"],
        )
    ],
)
