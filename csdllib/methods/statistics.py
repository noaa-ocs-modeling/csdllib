"""
@author: Sergey.Vinogradov@noaa.gov

Metrics for comparing a model time series (m) with observations (d).

References:
    Hess, K.W., et al. (2003). NOS standards for evaluating operational nowcast
        and forecast hydrodynamic model systems. NOAA Technical Report NOS CS 17.
        https://repository.library.noaa.gov/view/noaa/2460
    Nash, J.E. and Sutcliffe, J.V. (1970). River flow forecasting through
        conceptual models part I: A discussion of principles. Journal of
        Hydrology, 10(3), 282-290.
        https://doi.org/10.1016/0022-1694(70)90255-6
    Pearson, K. (1896). Mathematical contributions to the theory of evolution.
        III. Regression, heredity, and panmixia. Philosophical Transactions of
        the Royal Society of London, Series A, 187, 253-318.
        https://doi.org/10.1098/rsta.1896.0007
    Willmott, C.J. (1981). On the validation of models. Physical Geography, 2,
        184-194. https://doi.org/10.1080/02723646.1981.10642213
"""

import numpy as np

#==============================================================================
def rms(V):
    """
    Returns Root Mean Squared of the time series V (np.array)
    """    
    ind  = np.logical_not(np.isnan(V))
    V    = V[ind]
    summ = np.sum(V**2)
    N    = 1.0*len(V)
    if N>0:
        return np.sqrt( summ/N )
    else:
        return np.nan

#==============================================================================
def bias(m, d):
    """
    Returns linear bias 
    """    
    return np.nanmean(m) - np.nanmean(d)

#==============================================================================
def peak(m, d):
    """
    Returns d peak over/underestimation by m
    """    
    return np.nanmax(m) - np.nanmax(d)

#==============================================================================
def plag(dates, m, d):
    """
    Returns m peak lag occurrence with respect to peak in d, in minutes
    """    
    return (dates[np.nanargmax(m)] - dates[np.nanargmax(d)]).total_seconds()/60.

#==============================================================================
def pbrnse(m, d):
    """
    Returns the positive part of the bias-removed Nash-Sutcliffe efficiency
    (PBRNSE), unitless, from 0 to 1 (best):
        max(0, 1 - var(d-m)/var(d))
    This is the Nash-Sutcliffe efficiency (Nash and Sutcliffe, 1970) after
    removing the mean bias, with negative values set to 0. The name PBRNSE is
    introduced here.
    m and d must be valid at the same times, as arranged in metrics().
    """    
    brnse = 1. - np.nanvar(d-m)/np.nanvar(d)
    if brnse < 0:
        brnse = 0.
    return brnse

#==============================================================================
def wia(m, d):
    """
    Returns the Willmott Index of Agreement (Willmott, 1981), unitless,
    from 0 to 1 (best):
        1 - sum((m-d)**2) / sum((|m-mean(d)| + |d-mean(d)|)**2)
    m and d must be valid at the same times, as arranged in metrics().
    """    
    return 1-np.nansum((m-d)**2)/ np.nansum( (np.abs(m-np.nanmean(d)) + np.abs(d-np.nanmean(d)))**2 )

#==============================================================================
def cc(m, d):
    """
    Returns the Pearson correlation coefficient (Pearson, 1896), unitless,
    from -1 to 1 (best):
        sum((d-mean(d))*(m-mean(m))) /
        (sqrt(sum((d-mean(d))**2)) * sqrt(sum((m-mean(m))**2)))
    m and d must be valid at the same times, as arranged in metrics().
    """    
    return np.nansum( (d-np.nanmean(d))*(m-np.nanmean(m)) ) / \
                    (np.sqrt(np.nansum( (d-np.nanmean(d))**2 ))* \
                     np.sqrt(np.nansum( (m-np.nanmean(m))**2 )) )

#==============================================================================
def metrics (data, model, dates):
    """    
    data and model (np.arrays) projected on the 
    same time scale 'dates' (datetime).
    Only times when both data and model are valid are used.
    Computes: 
        rmsd - root mean square difference (Hess et al., 2003), in data units 
        peak - difference in max values in data and model, in data units
        plag - difference in occurrence time of the maxima, in minutes
        bias - mean of model minus mean of data (Hess et al., 2003), in data units 
        pbrnse - positive part of the bias-removed Nash-Sutcliffe efficiency,
                 unitless, 0 to 1 (best)
        wia  - Willmott Index of Agreement, unitless, 0 to 1 (best)
        cc   - Pearson correlation coefficient, unitless, -1 to 1 (best)
        npts - number of times when both data and model are valid
    See the individual functions for formulas, and the top of this file for
    references.
    """
    rmsd = np.nan
    peak = np.nan
    plag = np.nan
    bias = np.nan
    pbrnseVal = np.nan
    wiaVal    = np.nan
    ccVal     = np.nan
    
    valid = ~np.isnan(model-data)
    npts  = np.count_nonzero(valid) 
    if npts:
        # Keep only the times when both data and model are valid
        data  = np.asarray(data)[valid]
        model = np.asarray(model)[valid]
        dates = np.asarray(dates)[valid]

        rmsd = rms(model-data)
        peak = np.nanmax(model) - np.nanmax(data)
        plag = (dates[np.nanargmax(model)] - dates[np.nanargmax(data)]).total_seconds() 
        plag = plag/60. #in minutes
        bias = np.nanmean(model) - np.nanmean(data)
        pbrnseVal = pbrnse(model, data)
        wiaVal    = wia(model, data)
        ccVal     = cc(model, data)
    
    return {'rmsd': rmsd, 
            'peak': peak,
            'plag': plag,
            'bias': bias,
            'pbrnse': pbrnseVal,
            'wia': wiaVal,
            'cc': ccVal,
            'npts': npts}
