"""
DiamondReports: Scheduled analytics report generation.

DiamondReports generates periodic summary reports from collected metrics.
Supports DiamondReportTemplates for customizable report layouts.

NOTE: This module is NOT imported by any other FluxEngine component.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any


@dataclass
class DiamondReportTemplate:
    """Template defining the structure and content of a generated report.

    Attributes:
        template_id: Unique identifier for this template.
        title: Report title displayed in the header.
        sections: Ordered list of section names to include.
        format: Output format (html, json, csv).
        created_at: Timestamp when the template was created.
    """

    template_id: str
    title: str
    sections: list[str] = field(default_factory=lambda: ["summary", "details"])
    format: str = "html"
    created_at: float = field(default_factory=time.time)


@dataclass
class DiamondReport:
    """A generated report instance.

    Attributes:
        report_id: Unique identifier for this report.
        template_id: ID of the DiamondReportTemplate used to generate it.
        generated_at: Timestamp when the report was generated.
        content: The report content as a dictionary of sections.
        format: Output format of this report.
    """

    report_id: str
    template_id: str
    generated_at: float = field(default_factory=time.time)
    content: dict[str, Any] = field(default_factory=dict)
    format: str = "html"


@dataclass
class DiamondScheduleEntry:
    """A scheduled report generation job.

    Attributes:
        template_id: ID of the template to generate.
        interval_seconds: How often to generate the report.
        last_run: Timestamp of the last generation.
        next_run: Timestamp of the next scheduled generation.
        enabled: Whether this schedule is active.
    """

    template_id: str
    interval_seconds: float
    last_run: float | None = None
    next_run: float = field(default_factory=time.time)
    enabled: bool = True


class DiamondReports:
    """Scheduled analytics report generation service.

    DiamondReports manages DiamondReportTemplates and schedules periodic
    report generation. Reports can be generated on-demand or automatically
    at configured intervals.
    """

    def __init__(self) -> None:
        self._templates: dict[str, DiamondReportTemplate] = {}
        self._schedules: list[DiamondScheduleEntry] = []
        self._generated_reports: list[DiamondReport] = []
        self._report_counter: int = 0

    def register_template(self, template: DiamondReportTemplate) -> None:
        """Register a new DiamondReportTemplate.

        Args:
            template: The template to register.

        Raises:
            ValueError: If a template with the same ID already exists.
        """
        if template.template_id in self._templates:
            raise ValueError(f"DiamondReportTemplate '{template.template_id}' already registered")
        self._templates[template.template_id] = template

    def schedule(self, template_id: str, interval: float) -> DiamondScheduleEntry:
        """Schedule periodic report generation for a template.

        Args:
            template_id: ID of the template to schedule.
            interval: Generation interval in seconds.

        Returns:
            The created DiamondScheduleEntry.

        Raises:
            KeyError: If the template_id is not registered.
        """
        if template_id not in self._templates:
            raise KeyError(f"DiamondReportTemplate '{template_id}' not found")
        entry = DiamondScheduleEntry(template_id=template_id, interval_seconds=interval)
        self._schedules.append(entry)
        return entry

    def generate_now(self, template_id: str) -> DiamondReport:
        """Generate a report immediately from a registered template.

        Args:
            template_id: ID of the template to generate from.

        Returns:
            The generated DiamondReport.

        Raises:
            KeyError: If the template_id is not registered.
        """
        if template_id not in self._templates:
            raise KeyError(f"DiamondReportTemplate '{template_id}' not found")
        template = self._templates[template_id]
        self._report_counter += 1
        report = DiamondReport(
            report_id=f"report_{self._report_counter}_{int(time.time())}",
            template_id=template_id,
            content={section: {} for section in template.sections},
            format=template.format,
        )
        self._generated_reports.append(report)
        return report

    def list_templates(self) -> list[DiamondReportTemplate]:
        """Return all registered DiamondReportTemplates.

        Returns:
            List of DiamondReportTemplate instances.
        """
        return list(self._templates.values())

    def get_generated_reports(self) -> list[DiamondReport]:
        """Return all previously generated reports.

        Returns:
            List of DiamondReport instances.
        """
        return list(self._generated_reports)
