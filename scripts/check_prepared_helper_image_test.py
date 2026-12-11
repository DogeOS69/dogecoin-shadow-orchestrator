import unittest

from check_prepared_helper_image import check_helper_image


IMAGE = "debian:trixie-slim@sha256:" + "a" * 64
OTHER_IMAGE = "debian:trixie-slim@sha256:" + "b" * 64
DOCKERFILE = f"FROM {IMAGE} AS build\nFROM {IMAGE} AS runtime\n"
MANIFEST = 'PREPARED_HELPER_IMAGE="${PREPARED_HELPER_IMAGE:-' + IMAGE + '}"\n'


class PreparedHelperImageTest(unittest.TestCase):
    def test_matching_defaults(self):
        self.assertEqual(check_helper_image(DOCKERFILE, MANIFEST), IMAGE)

    def test_dependabot_update_requires_helper_update(self):
        with self.assertRaisesRegex(ValueError, "differs from Dockerfile"):
            check_helper_image(DOCKERFILE.replace(IMAGE, OTHER_IMAGE), MANIFEST)

    def test_docker_stages_cannot_drift(self):
        with self.assertRaisesRegex(ValueError, "share one pinned"):
            check_helper_image(f"FROM {IMAGE}\nFROM {OTHER_IMAGE}\n", MANIFEST)

    def test_unrecognized_or_unpinned_defaults_fail_closed(self):
        for dockerfile, manifest in (
            ("", MANIFEST),
            ("FROM debian:trixie-slim\n", MANIFEST),
            (DOCKERFILE, ""),
            (DOCKERFILE, MANIFEST + MANIFEST),
            (DOCKERFILE, MANIFEST.replace(IMAGE, "debian:trixie-slim")),
        ):
            with self.subTest(dockerfile=dockerfile, manifest=manifest):
                with self.assertRaises(ValueError):
                    check_helper_image(dockerfile, manifest)


if __name__ == "__main__":
    unittest.main()
