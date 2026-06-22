package server

// Addr returns the server's bound TCP address (e.g. "127.0.0.1:6380").
// Useful for tests that pass :0 to get a random port.
func (s *Server) Addr() string {
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}
