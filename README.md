# CSDLLIB
# 
@Sergey.Vinogradov@noaa.gov

Python3 framework of libraries required for interfacing with,
and pre- and post-processing of the NOAA National Ocean Service's
2D and 3D Coastal Ocean Models.

## Metrics

`csdllib.methods.statistics.metrics()` compares a model time series (M) with observations (D). It uses only the times when both are valid.

| Key | Metric | Units | Range (best) | Reference |
|---|---|---|---|---|
| `rmsd` | Root mean square difference | data units | 0 and up (0) | Hess et al. (2003) |
| `peak` | Maximum of M minus maximum of D | data units | any (0) | |
| `plag` | Time of the maximum of M minus time of the maximum of D | minutes | any (0) | |
| `bias` | Mean of M minus mean of D | data units | any (0) | Hess et al. (2003) |
| `pbrnse` | Positive part of the bias-removed Nash-Sutcliffe efficiency: `max(0, 1 - var(D-M)/var(D))` | unitless | 0 to 1 (1) | Based on Nash and Sutcliffe (1970) |
| `wia` | Willmott Index of Agreement | unitless | 0 to 1 (1) | Willmott (1981) |
| `cc` | Pearson correlation coefficient | unitless | -1 to 1 (1) | Pearson (1896) |
| `npts` | Number of times when both M and D are valid | unitless | | |

PBRNSE is the Nash-Sutcliffe efficiency after removing the mean bias, with negative values set to 0. The name is introduced here.

References:

- Hess, K.W., et al. (2003). NOS standards for evaluating operational nowcast and forecast hydrodynamic model systems. NOAA Technical Report NOS CS 17. https://repository.library.noaa.gov/view/noaa/2460
- Nash, J.E. and Sutcliffe, J.V. (1970). River flow forecasting through conceptual models part I: A discussion of principles. Journal of Hydrology, 10(3), 282-290. https://doi.org/10.1016/0022-1694(70)90255-6
- Pearson, K. (1896). Mathematical contributions to the theory of evolution. III. Regression, heredity, and panmixia. Philosophical Transactions of the Royal Society of London, Series A, 187, 253-318. https://doi.org/10.1098/rsta.1896.0007
- Willmott, C.J. (1981). On the validation of models. Physical Geography, 2, 184-194. https://doi.org/10.1080/02723646.1981.10642213

## TODO

Use 

```import csdllib.oper.sys.msg as msg```

to shorten calls.


Disclaimer
The United States Department of Commerce (DOC) GitHub project code is provided on an 'as is' basis and the user assumes responsibility for its use. DOC has relinquished control of the information and no longer has responsibility to protect the integrity, confidentiality, or availability of the information. Any claims against the Department of Commerce stemming from the use of its GitHub project will be governed by all applicable Federal law. Any reference to specific commercial products, processes, or services by service mark, trademark, manufacturer, or otherwise, does not constitute or imply their endorsement, recommendation or favoring by the Department of Commerce. The Department of Commerce seal and logo, or the seal and logo of a DOC bureau, shall not be used in any manner to imply endorsement of any commercial product or activity by DOC or the United States Government.
