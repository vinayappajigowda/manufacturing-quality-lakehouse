# SOP-QA-002: Statistical Process Control and Out-of-Control Response
> Fictional SOP written for a portfolio project. Not a real company procedure.

## 1. Purpose
Defines how process sensors are monitored with control charts and how operators and engineers respond to out-of-control signals.

## 2. Control limits
Control limits are set at the mean plus or minus 3 standard deviations, calculated from runs that passed final test. Sensors with zero variation are excluded from SPC. Limits are recalculated only through change control after a process change.

## 3. Out-of-control signals
A signal is: one point beyond the control limits; a run of 8 consecutive points on one side of the mean; or 6 points steadily increasing or decreasing.

## 4. Response
On one out-of-control point, the operator checks the sensor and records the event. On 3 or more out-of-control points for the same sensor within a shift, the process engineer reviews the equipment and checks sensor calibration under SOP-MFG-010. If the signal coincides with failed runs or a yield drop, raise a deviation under SOP-QA-001.

## 5. Prioritisation
When many sensors signal at once, investigate first the sensors with the strongest statistical link to failure, then sensors with high out-of-control counts on failed runs.
