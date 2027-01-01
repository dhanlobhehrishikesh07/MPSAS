# A5 part 32: drawing files by D-009 (level: reading)
Method: diagram data unpacked (mxfile text, PNG tEXt, SVG content attribute, HTML data-mxgraph). Identical files
grouped by hash (three pairs: overview drawio = archive xml, visual-master drawio = archive 10-12,
overview PNG = archive PNG). 913 distinct box texts and all distinct arrows with labels read once each
(the script reports 1304 because it also counts arrow labels as texts). The Mermaid
SVG has no diagram data; its foreignObject texts not already seen in the drawio were read.
Images: 501 distinct PNG viewed on nine contact sheets at half size: picture copies of text labels, and clip art.
One embedded SVG icon rendered and viewed. Overview PNG picture viewed only reduced (layout); its text came from
the packed diagram data. Other draw.io clip art is referenced by library path, not embedded.
Colours (function diagrams): red = function box, mostly with a warning sign (158 of 166); grey = function box
(21 also carry a warning, so colour is not a reliable warning mark); amber = global state; dark = headers; dashed
violet = outside or not drawn. The 10-08 versions also colour state read/write arrows amber. Overview: no code.
Throttling content: the overview diagrams say nothing about lanes, gates, limits or probing. The function diagrams
do. Checked against code or findings: SYNC_DISPATCH_POOL (F-176), compute_resume_delay (F-012), calibration
project argument (F-126), 50 % upload threshold (F-014), 4.0 large-file threshold (matches), lease heartbeat only
on a non-zero grant (matches code, F-180), line references (F-177).
NOT CHECKED: the other behaviour and warning statements on the gate, monitor, fleet, calibration and worker-pool
boxes, one by one, and parameter signatures. So the five function-diagram files stay PARTIAL.
