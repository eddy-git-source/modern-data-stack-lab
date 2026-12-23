import datalab_datagen


def test_package_exposes_installed_version() -> None:
    assert datalab_datagen.__version__ == "0.1.0"
