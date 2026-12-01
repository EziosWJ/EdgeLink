package rule

import (
	"fmt"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/point"
)

// SnapshotCondition evaluates a static condition with strict quality for all
// referenced points, including points in branches that can short-circuit.
type SnapshotCondition struct {
	condition condition
	refs      map[pointRef]struct{}
}

func CompileSnapshotCondition(source config.Condition, device string) (SnapshotCondition, error) {
	if err := requireStaticCondition(source); err != nil {
		return SnapshotCondition{}, err
	}
	refs := make(map[pointRef]struct{})
	compiled, err := compileCondition(source, device, refs)
	return SnapshotCondition{condition: compiled, refs: refs}, err
}

func requireStaticCondition(source config.Condition) error {
	switch source.Op {
	case "changed", "rising_edge", "falling_edge":
		return fmt.Errorf("%s requires a point event", source.Op)
	}
	for _, child := range source.Children {
		if err := requireStaticCondition(child); err != nil {
			return err
		}
	}
	return nil
}

// MatchSnapshotConditions checks every dependency before evaluating the AST.
func MatchSnapshotConditions(conditions []SnapshotCondition, values []point.PointValue) error {
	view := evaluation{latest: make(map[pointRef]point.PointValue, len(values))}
	for _, value := range values {
		view.latest[pointRef{value.DeviceID, value.PointID}] = value
	}
	for i, compiled := range conditions {
		for ref := range compiled.refs {
			value, ok := view.latest[ref]
			if !ok {
				return fmt.Errorf("point %s.%s is unavailable", ref.device, ref.id)
			}
			if value.Quality != point.QualityGood {
				return fmt.Errorf("point %s.%s has quality %s", ref.device, ref.id, value.Quality)
			}
		}
		if !compiled.condition.match(view) {
			return fmt.Errorf("condition %d did not match", i+1)
		}
	}
	return nil
}
