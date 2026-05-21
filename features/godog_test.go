package features

import (
	"testing"

	"github.com/cucumber/godog"
	"github.com/mdshahjahanmiah/notifyx/features/steps"
)

func TestFeatures(t *testing.T) {
	suite := godog.TestSuite{
		Name: "notifyx",
		ScenarioInitializer: func(ctx *godog.ScenarioContext) {
			steps.InitializeScenario(ctx)
		},
		Options: &godog.Options{
			Format: "pretty",
			Paths:  []string{"."},
		},
	}

	if suite.Run() != 0 {
		t.Fatal("feature tests failed")
	}
}
