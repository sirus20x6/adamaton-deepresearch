package workflows

import "testing"

func TestPickExecFailingPath(t *testing.T) {
	const fallback = "04_coding/repo/experiments/exp_001/run.py"
	cases := []struct {
		name   string
		stderr string
		want   string
	}{
		{
			name:   "explicit experiment path",
			stderr: "Traceback (most recent call last):\n  File \"experiments/exp_002/run.py\", line 40",
			want:   "04_coding/repo/experiments/exp_002/run.py",
		},
		{
			name:   "path terminated by colon",
			stderr: "experiments/exp_003/run.py:12: RuntimeError",
			want:   "04_coding/repo/experiments/exp_003/run.py",
		},
		{
			name:   "no experiments mention",
			stderr: "CUDA out of memory",
			want:   fallback,
		},
		{
			name:   "experiments dir but not a .py file",
			stderr: "ls: cannot access experiments/exp_004",
			want:   fallback,
		},
		{
			name:   "empty stderr",
			stderr: "",
			want:   fallback,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := pickExecFailingPath(c.stderr); got != c.want {
				t.Errorf("pickExecFailingPath(%q) = %q, want %q", c.stderr, got, c.want)
			}
		})
	}
}
