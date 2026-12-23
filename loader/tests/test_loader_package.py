import datalab_loader


def test_package_exposes_installed_version() -> None:
    assert datalab_loader.__version__ == "0.1.0"
