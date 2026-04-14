//go:build no_prometheus

package metrics

func NewRecorder(namespace string, enabled bool) *Recorder {
	return newRecorder()
}
