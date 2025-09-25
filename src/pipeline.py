import os
from abc import ABC, abstractmethod
from typing import Any, Dict, List, Tuple, Type, Union, Optional, TypedDict, TypeVar, Generic, Mapping
from graphviz import Source

StageDef = Tuple[Type[Any], Dict[str, Any]]  # e.g. (StageClass, {"numbers": [...], "model": (ModelClass, {...})})
ConfigItem = Union[StageDef, Any]            # either (Class, dict) or already-instantiated object

TInputs = TypeVar("TInputs")
TOutputs = TypeVar("TOutputs")

class PipelineStage(Generic[TInputs, TOutputs], ABC):
    def __init__(self,
                 input_paths: TInputs,
                 output_paths: Optional[TOutputs] = None) -> None:
        self.input_paths: TInputs = input_paths
        self.output_paths: Optional[TOutputs] = output_paths

    @abstractmethod
    def execute(self):
        pass

class Pipeline:

    def __init__(self,
                 data_path: str,
                 stages: List[PipelineStage],
                 #stage_defs: List[ConfigItem],
                 **dependencies: Any) -> None:
        """
        data_path: path to data directory
        stages: list of pipeline stages
        stage_defs: list of (Class, {settings}) tuples or pre-instantiated objects
        dependencies: shared dependencies (logger, db, etc.)
        """
        self.data_path = data_path
        self.stages = stages
        self.dependencies: Dict[str, Any] = dependencies
        #self.stages = [self._build_component(stage_def, must_be_stage=True) for stage_def in stage_defs]


    def _build_component(self, comp_def: ConfigItem, must_be_stage: bool = False) -> Any:
        """
        Recursively instantiate a component.

        comp_def can be:
          - (Class, {settings...}) → will be instantiated
          - an already-instantiated object → returned as-is

        Returns:
            instantiated object
        """
        if not isinstance(comp_def, tuple):
            return comp_def  # already an instance

        cls: Type[Any]
        settings: Dict[str, Any]
        cls, settings = comp_def

        if must_be_stage and not issubclass(cls, PipelineStage):
            raise TypeError(f"{cls.__name__} must inherit from PipelineStage")

        built_kwargs: Dict[str, Any] = {}
        for key, value in settings.items():
            if isinstance(value, tuple):
                built_kwargs[key] = self._build_component(value)  # recurse
            else:
                built_kwargs[key] = value

        return cls(**self.dependencies, **built_kwargs)

    def _check_availability_of_input_data(self) -> List[Tuple[PipelineStage, Dict[str, str]]]:
        """
        For each stage, verify that every required input path is available *either*:
          - as an existing file/dir under self.data_path, or
          - as an output of any *earlier* stage in the pipeline order.

        Returns:
            A list of (stage, missing_inputs) for stages that have unmet inputs.
            missing_inputs maps the input name -> relative path that is missing.

        Notes:
            - Input/Output dicts are {name: relative_path}.
            - "relative_path" is resolved against self.data_path when checking the filesystem.
        """
        missing_report: List[Tuple[PipelineStage, Dict[str, str]]] = []

        # Tracks relative paths that will be created by previously run stages in this pipeline
        available_from_previous_stages = set()

        for stage in self.stages:
            missing_for_stage: Dict[str, str] = {}

            # Check each required input
            for name, rel_path in (stage.input_paths or {}).items():
                if rel_path in available_from_previous_stages:
                    continue  # will be produced earlier in this pipeline

                abs_path = os.path.join(self.data_path, rel_path)
                if not os.path.exists(abs_path):
                    missing_for_stage[name] = rel_path

            if missing_for_stage:
                missing_report.append((stage, missing_for_stage))

            # Whatever this stage *claims* to output becomes available for later stages
            for rel_path in (stage.output_paths or {}).values():
                available_from_previous_stages.add(rel_path)

        return missing_report

    def _create_data_flow_diagram(self) -> None:
        """
        Creates a diagram that shows all Pipeline stage names (vertical).
        For each stage node, shows its outputs (name -> path).
        For each stage input, draws an arrow showing where the file comes from:
          - from a previous stage that produces the relative path, or
          - from "Disk" if it exists under self.data_path.
        Saves Graphviz DOT and (if possible) renders PNG into self.data_path.
        Also writes a Mermaid (.mmd) fallback.
        """
        os.makedirs(self.data_path, exist_ok=True)
        dot_path = os.path.join(self.data_path, "pipeline_data_flow.gv")
        png_path = os.path.join(self.data_path, "pipeline_data_flow.png")
        mmd_path = os.path.join(self.data_path, "pipeline_data_flow.mmd")

        # Map rel_path -> producing stage index
        producer_for_path: Dict[str, int] = {}
        for idx, stage in enumerate(self.stages):
            for rel_out in (stage.output_paths or {}).values():
                producer_for_path[rel_out] = idx

        # Build Graphviz DOT
        lines = []
        lines.append('digraph Pipeline {')
        lines.append('  rankdir=TB;')  # vertical layout
        lines.append('  node [shape=record, fontsize=10];')
        lines.append('  labelloc="t";')
        lines.append('  label="Pipeline Data Flow";')

        # Disk node
        lines.append('  disk [shape=folder, label="Disk"];')

        # Stage nodes with outputs listed
        for idx, stage in enumerate(self.stages):
            stage_name = stage.__class__.__name__
            # Build a label with outputs as lines: name: path
            output_lines = []
            if stage.output_paths:
                for name, rel in stage.output_paths.items():
                    output_lines.append(f"{name}: {rel}")
            outputs_text = "\\l".join(output_lines) + ("\\l" if output_lines else "")

            label = f"{{ {stage_name} | <out> {outputs_text} }}"
            lines.append(f'  stage_{idx} [label="{label}"];')

        # Edges for inputs
        for idx, stage in enumerate(self.stages):
            for in_name, rel_in in (stage.input_paths or {}).items():
                src = None
                if rel_in in producer_for_path and producer_for_path[rel_in] < idx:
                    # produced by a previous stage
                    src = f"stage_{producer_for_path[rel_in]}"
                else:
                    # if on disk, draw from disk; else still draw from disk to visualize "expected from disk"
                    abs_in = os.path.join(self.data_path, rel_in)
                    src = "disk"

                # Edge with label "name: path"
                safe_label = f"{in_name}: {rel_in}".replace('"', r'\"')
                lines.append(f'  {src} -> stage_{idx} [label="{safe_label}", fontsize=9];')

        lines.append('}')
        with open(dot_path, "w", encoding="utf-8") as f:
            f.write("\n".join(lines))

        # Try rendering PNG with graphviz if available
        try:
            # Requires: pip install graphviz AND Graphviz system binaries installed
            src = Source("\n".join(lines))
            src.format = "png"
            #src.render(filename=os.path.splitext(dot_path)[0], cleanup=True)  # writes .png next to .gv
            # Explicitly render to png_path
            src.render(filename=png_path, cleanup=True)
        except Exception as e:
            print(f"[WARN] Could not render Graphviz PNG: {e}")

        # Mermaid fallback (also useful even if PNG is created)
        mmd = []
        mmd.append("flowchart TB")
        mmd.append('  disk(["Disk"])')
        # nodes
        for idx, stage in enumerate(self.stages):
            stage_name = stage.__class__.__name__
            # show outputs under the node title
            outputs = []
            if stage.output_paths:
                for name, rel in stage.output_paths.items():
                    outputs.append(f"{name}: {rel}")
            out_text = "\\n".join(outputs) if outputs else ""
            mmd.append(f'  stage_{idx}["{stage_name}\\n{out_text}"]')

        # edges
        for idx, stage in enumerate(self.stages):
            for in_name, rel_in in (stage.input_paths or {}).items():
                if rel_in in producer_for_path and producer_for_path[rel_in] < idx:
                    src = f"stage_{producer_for_path[rel_in]}"
                else:
                    src = "disk"
                label = f"{in_name}: {rel_in}".replace('"', "'")
                mmd.append(f'  {src} -->|"{label}"| stage_{idx}')

        with open(mmd_path, "w", encoding="utf-8") as f:
            f.write("\n".join(mmd))

    def execute(self) -> None:
        """
        Execute stages sequentially after verifying that all inputs are satisfiable
        by existing data or earlier-stage outputs.
        """
        missing = self._check_availability_of_input_data()
        if missing:
            # Build a helpful error message
            lines = ["Unresolvable pipeline inputs detected:"]
            for stage, missing_inputs in missing:
                lines.append(f"- {stage.__class__.__name__}:")
                for name, rel in missing_inputs.items():
                    lines.append(f"    • '{name}' -> '{rel}' (not found under '{self.data_path}' "
                                 f"and not produced by any earlier stage)")
            raise FileNotFoundError("\n".join(lines))

        self._create_data_flow_diagram()

        # Run the stages in order
        for stage in self.stages:
            stage.execute()