# Media manifest

This manifest records the supplied final-selection folder and the current
publication boundary. Original supplied media remain preserved outside the
public source tree. The repository contains only designed, publication-safe
preview cards; no source-video frame is copied into the public tree. No upload
or hosting operation has been performed.

| Role | Selected file | SHA-256 | Technical summary | Status |
| --- | --- | --- | --- | --- |
| Main end-to-end demonstration | `FINAL_CORA_DEMO.mp4` | `3ff9e00de495cc3a63726f6fc7a561c527c953f860c97031e3cb72f6bdc41be2` | 18:01; 1920×1080; H.264; silent; no subtitles; 138,155,305 bytes | Review required; supplied cut contains terminal/private-environment material; a review-only masked derivative exists outside the public tree |
| Artifact translation explainer | `CORA_P0C_Artifact_Translation_Explainer_SILENT_1080p.mp4` | `b47c46304c3b1f7d02646485c366026446ceba794eb6d33d448482de108bbdcd` | 02:33; 1920×1080; H.264; silent; no subtitles; 3,149,297 bytes | Technical review complete; rights and final selection pending |
| Main demonstration preview card | `docs/webinar/media/cora-p0c-main-demonstration-preview.svg` | `1328932b8a412f187bb06dd82c84f083d58624597b7727c5483bb6c0c9dcc7a3` | Repository-native SVG; publication-safe designed preview; no source-video frame or private identifier | Included for review navigation; not a video derivative |
| Artifact translation preview card | `docs/webinar/media/cora-p0c-artifact-translation-preview.svg` | `00064fbab57cd8142cc3a14b237803c589416978631138d72ef6ca88e2d02b4c` | Repository-native SVG; publication-safe designed preview; no source-video frame or private identifier | Included for review navigation; not a video derivative |
| Day 1 presentation | `MINERVA_Day1_Cloud_HPC_Convergence_Light_Professional(2).pdf` | `5a840cf8c30ef618562055cabd351ba989d7729bb2406c8b401f7401392c9217` | 18 pages; 1,893,882 bytes | Copied to `docs/webinar/MINERVA_Day1_Cloud_HPC.pdf`; rights and approval pending |
| Day 2 presentation | `MINERVA_Day2_CORA_Slides_1-17.pdf` | `6c87573fbd01f649212d908607308e7aba091b8b69773c67986ce5d48c3d8087` | 17 pages; 4,486,647 bytes | Copied to `docs/webinar/MINERVA_Day2_CORA.pdf`; rights and approval pending |

The two supplied PDFs were inspected for visible confidential strings, URLs,
attachments, annotations, and common credential/path patterns; none was found
in the local checks. They contain presentation branding and attribution that
still require institutional approval. The videos have no audio tracks or
subtitles. The main video contains terminal footage with private-environment
identifiers and must not be distributed in its supplied form without a
separate confidentiality decision.

The historical “Certified Live Demo” wording can refer to the historical P0-C
run because the later append-only report revision certified that run. It must
not be read as fresh certification of this public candidate. The candidate has
not undergone a fresh infrastructure-connected execution.

Proposed GitHub Release names, descriptions, and pending links are maintained
in [`docs/webinar/RELEASE_ASSETS.md`](../webinar/RELEASE_ASSETS.md). No
publication-ready video derivative is approved in this candidate.
