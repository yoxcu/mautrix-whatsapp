// mautrix-whatsapp - A Matrix-WhatsApp puppeting bridge.
// Copyright (C) 2026 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package msgconv

import (
	"strings"
	"testing"

	"go.mau.fi/util/exmime"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
	"maunium.net/go/mautrix/event"
)

func TestPrepareMediaMessage_Body(t *testing.T) {
	const (
		oggMime = "audio/ogg; codecs=opus"
		mp3Mime = "audio/mpeg"
		jpgMime = "image/jpeg"
		mp4Mime = "video/mp4"
		pdfMime = "application/pdf"
		caption = "Hello from WhatsApp"
	)
	tests := []struct {
		name     string
		msg      MediaMessage
		msgType  event.MessageType
		fileName string
		// caption is the expected body. If empty, the body is expected to be the file name.
		caption string
	}{{
		name:     "VoiceMessage",
		msg:      &waE2E.AudioMessage{Mimetype: proto.String(oggMime), PTT: proto.Bool(true)},
		msgType:  event.MsgAudio,
		fileName: "Voice message" + exmime.ExtensionFromMimetype(oggMime),
	}, {
		name:     "Audio",
		msg:      &waE2E.AudioMessage{Mimetype: proto.String(mp3Mime)},
		msgType:  event.MsgAudio,
		fileName: "audio" + exmime.ExtensionFromMimetype(mp3Mime),
	}, {
		name:     "Image",
		msg:      &waE2E.ImageMessage{Mimetype: proto.String(jpgMime)},
		msgType:  event.MsgImage,
		fileName: "image" + exmime.ExtensionFromMimetype(jpgMime),
	}, {
		name:     "Video",
		msg:      &waE2E.VideoMessage{Mimetype: proto.String(mp4Mime)},
		msgType:  event.MsgVideo,
		fileName: "video" + exmime.ExtensionFromMimetype(mp4Mime),
	}, {
		name:     "Document",
		msg:      &waE2E.DocumentMessage{Mimetype: proto.String(pdfMime), FileName: proto.String("report.pdf")},
		msgType:  event.MsgFile,
		fileName: "report.pdf",
	}, {
		name:     "ImageWithCaption",
		msg:      &waE2E.ImageMessage{Mimetype: proto.String(jpgMime), Caption: proto.String(caption)},
		msgType:  event.MsgImage,
		fileName: "image" + exmime.ExtensionFromMimetype(jpgMime),
		caption:  caption,
	}, {
		name:     "VideoWithCaption",
		msg:      &waE2E.VideoMessage{Mimetype: proto.String(mp4Mime), Caption: proto.String(caption)},
		msgType:  event.MsgVideo,
		fileName: "video" + exmime.ExtensionFromMimetype(mp4Mime),
		caption:  caption,
	}, {
		name: "DocumentWithCaption",
		msg: &waE2E.DocumentMessage{
			Mimetype: proto.String(pdfMime),
			FileName: proto.String("report.pdf"),
			Caption:  proto.String(caption),
		},
		msgType:  event.MsgFile,
		fileName: "report.pdf",
		caption:  caption,
	}}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			data := prepareMediaMessage(test.msg)
			if data.MsgType != test.msgType {
				t.Errorf("unexpected msgtype: got %q, want %q", data.MsgType, test.msgType)
			}
			if data.FileName == "" || data.FileName != test.fileName {
				t.Errorf("unexpected filename: got %q, want %q", data.FileName, test.fileName)
			}
			wantBody := test.caption
			if wantBody == "" {
				wantBody = test.fileName
			}
			if data.Body != wantBody {
				t.Errorf("unexpected body: got %q, want %q", data.Body, wantBody)
			}
			isVoice := data.MSC3245Voice != nil
			if hasPrefix := strings.HasPrefix(data.FileName, "Voice message"); hasPrefix != isVoice {
				t.Errorf("voice flag is %t, but filename is %q", isVoice, data.FileName)
			}
		})
	}
}
