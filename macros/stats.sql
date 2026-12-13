{#-
  Small statistics helpers, written in SQL so readouts run inside the warehouse.
-#}

{#- Standard normal CDF, Phi(z). Uses the Abramowitz and Stegun 7.1.26 approximation of erf
    (absolute error below 1.5e-7), which is plenty for p-values in a readout. -#}
{% macro normal_cdf(z) -%}
    (0.5 * (1 + sign({{ z }}) * (1 - (
        (((((1.061405429 * (1 / (1 + 0.3275911 * abs({{ z }}) / sqrt(2)))
           - 1.453152027) * (1 / (1 + 0.3275911 * abs({{ z }}) / sqrt(2)))
           + 1.421413741) * (1 / (1 + 0.3275911 * abs({{ z }}) / sqrt(2)))
           - 0.284496736) * (1 / (1 + 0.3275911 * abs({{ z }}) / sqrt(2)))
           + 0.254829592) * (1 / (1 + 0.3275911 * abs({{ z }}) / sqrt(2))))
        * exp(-({{ z }}) * ({{ z }}) / 2)
    ))))
{%- endmacro %}

{#- Two-sided p-value for a z statistic. -#}
{% macro two_sided_p(z) -%}
    (2 * (1 - {{ normal_cdf('abs(' ~ z ~ ')') }}))
{%- endmacro %}

{#- z value for a two-sided confidence interval at the project's alpha (0.05 -> 1.96). -#}
{% macro z_critical() -%}
    {%- set alpha = var('alpha') | float -%}
    {%- if alpha == 0.05 -%}1.959964{%- elif alpha == 0.01 -%}2.575829{%- elif alpha == 0.1 -%}1.644854{%- else -%}
    {{ exceptions.raise_compiler_error("alpha must be 0.05, 0.01 or 0.1") }}{%- endif -%}
{%- endmacro %}
