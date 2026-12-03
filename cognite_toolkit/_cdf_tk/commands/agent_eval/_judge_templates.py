"""Judge prompt templates for the eval scorers.

Copied verbatim from @arizeai/phoenix-evals 1.2.0 (Apache License 2.0, Copyright (c) Arize AI, Inc),
src/__generated__/default_templates. @cognite/cli uses these templates through that package, so using the
same text keeps the judging the same as `cognite agents eval`.

Templates use {{variable}} placeholders that are replaced as is, without escaping.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class JudgeTemplate:
    name: str
    template: str
    choices: dict[str, int | float]


JUDGE_TEMPLATES: dict[str, JudgeTemplate] = {
    "correctness": JudgeTemplate(
        name="correctness",
        template="\nYou are an expert evaluator labeling model outputs for correctness. Your task is to assign a classification based on the following criteria:\n\n<rubric>\n\nCORRECT - The response:\n\n- Provides accurate and complete information with no factual errors\n- Addresses all parts of the question\n- Is logically consistent with no contradictions\n- Uses precise, domain-appropriate terminology\n- Avoids ambiguous or misleading language\n\n\nINCORRECT - The response contains any of:\n\n- Factual errors or inaccuracies\n- Incomplete or partial answers\n- Misleading or ambiguous statements\n- Incorrect terminology\n- Logical inconsistencies\n- Missing key information\n\n</rubric>\n\n<data>\n\n<input>\n{{input}}\n</input>\n\n<output>\n{{output}}\n</output>\n\n</data>\n\nCarefully read the input and output and check for factual accuracy and completeness. Focus on correctness of information rather than verboseness or style.\n\nIs the output correct or incorrect?\n",
        choices={"correct": 1, "incorrect": 0},
    ),
}
