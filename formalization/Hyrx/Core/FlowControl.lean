import Hyrx.Core.Model

namespace Hyrx
namespace Core

/-- Abstract TCP byte-window state. Negative values represent overshoot. -/
structure FlowWindowState where
  sendWindow : Int
  receiveWindow : Int
  maxWindow : Int
  blocked : Bool
  deriving Repr, DecidableEq

def flowCanSend (window : FlowWindowState) : Bool :=
  window.sendWindow > 0

def recordFlowSend (window : FlowWindowState) (bytesSent : Int) :
    FlowWindowState :=
  let next := window.sendWindow - bytesSent
  { window with
    sendWindow := next
    blocked := if next <= 0 then true else window.blocked }

def adjustFlowSendWindow (window : FlowWindowState) (newWindow : Int) :
    FlowWindowState :=
  { window with
    sendWindow := newWindow
    blocked := if newWindow > 0 then false else window.blocked }

def recordFlowReceive (window : FlowWindowState) (bytesReceived : Int) :
    FlowWindowState :=
  { window with receiveWindow := window.receiveWindow - bytesReceived }

def grantFlowReceiveWindow (window : FlowWindowState) (newWindow : Int) :
    FlowWindowState :=
  { window with receiveWindow := newWindow }

def resetFlowWindow (window : FlowWindowState) : FlowWindowState :=
  { window with
    sendWindow := window.maxWindow
    receiveWindow := window.maxWindow
    blocked := false }

theorem send_window_nonpositive_blocks
    (window : FlowWindowState) (bytesSent : Int)
    (nonpositive : window.sendWindow - bytesSent <= 0) :
    (recordFlowSend window bytesSent).blocked = true := by
  simp [recordFlowSend, nonpositive]

theorem positive_adjustment_unblocks
    (window : FlowWindowState) (newWindow : Int)
    (positive : newWindow > 0) :
    (adjustFlowSendWindow window newWindow).blocked = false := by
  simp [adjustFlowSendWindow, positive]

theorem reset_unblocks (window : FlowWindowState) :
    (resetFlowWindow window).blocked = false := rfl

theorem reset_restores_send_window (window : FlowWindowState) :
    (resetFlowWindow window).sendWindow = window.maxWindow := rfl

theorem reset_restores_receive_window (window : FlowWindowState) :
    (resetFlowWindow window).receiveWindow = window.maxWindow := rfl

end Core
end Hyrx
