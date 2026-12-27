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
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.mau.fi/util/exmime"
	"go.mau.fi/util/lottie"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
	"maunium.net/go/mautrix/bridgev2"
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

func TestConvertMediaMessage_CachedPartBody(t *testing.T) {
	tests := []struct {
		name     string
		msg      MediaMessage
		wantBody string
	}{
		{"NoCaption", &waE2E.ImageMessage{Mimetype: proto.String("image/jpeg")}, "image.jpg"},
		{"NoCaptionOrMimetype", &waE2E.ImageMessage{}, "image.jpg"},
		{"Caption", &waE2E.ImageMessage{Caption: proto.String("New caption")}, "New caption"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cached := &bridgev2.ConvertedMessagePart{
				Type: event.EventMessage,
				Content: &event.MessageEventContent{
					MsgType:  event.MsgImage,
					Body:     "Old caption",
					FileName: "image.jpg",
				},
			}
			mc := &MessageConverter{}
			part, _ := mc.convertMediaMessage(context.Background(), test.msg, "photo", &types.MessageInfo{}, false, cached)
			if part.Content.Body != test.wantBody || part.Content.FileName != "image.jpg" {
				t.Errorf("unexpected body %q and filename %q, want body %q", part.Content.Body, part.Content.FileName, test.wantBody)
			}
		})
	}
}

func TestConvertMediaMessage_CachedForwardedPartBody(t *testing.T) {
	cached := &bridgev2.ConvertedMessagePart{
		Type: event.EventMessage,
		Content: &event.MessageEventContent{
			MsgType:  event.MsgImage,
			Body:     "Old caption",
			FileName: "image.jpg",
		},
	}
	cached.Content = cached.ToForward().WrapInContent()
	mc := &MessageConverter{}
	part, _ := mc.convertMediaMessage(context.Background(), &waE2E.ImageMessage{}, "photo", &types.MessageInfo{}, false, cached)
	if part.Content.MSC4553Forwarded == nil {
		t.Fatal("the edited part is no longer a forward")
	}
	if inner := part.Content.MSC4553Forwarded.Content; inner.Body != "image.jpg" || inner.FileName != "image.jpg" {
		t.Errorf("unexpected body %q and filename %q in the forwarded content", inner.Body, inner.FileName)
	}
}

func TestConvertAnimatedSticker_Body(t *testing.T) {
	// A converter that always fails, to check the error notice too.
	lottie.SetPath("/nonexistent/lottieconverter")
	t.Cleanup(func() {
		path, _ := exec.LookPath("lottieconverter")
		lottie.SetPath(path)
	})
	tests := []struct {
		name      string
		animation string
		target    string
		wantErr   bool
		wantBody  string
	}{
		{"NoMetadata", `{}`, "disable", false, "sticker.json"},
		{"Metadata", `{"metadata":{"customProps":{"accessibility-text":"Waving cat"}}}`, "disable", false, "Waving cat"},
		{"FailedConversion", `{}`, "png", true, "sticker.png"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			data, err := packTestSticker(t, test.animation)
			if err != nil {
				t.Fatal(err)
			}
			media := prepareMediaMessage(&waE2E.StickerMessage{Mimetype: proto.String("application/was")})
			media.TypeDescription = "sticker"
			mc := &MessageConverter{AnimatedStickerConfig: AnimatedStickerConfig{Target: test.target}}
			_, _, _, err = mc.convertAnimatedSticker(context.Background(), media, data)
			if (err != nil) != test.wantErr {
				t.Fatalf("unexpected error: %v", err)
			}
			if media.Body != test.wantBody {
				t.Errorf("unexpected body: got %q, want %q", media.Body, test.wantBody)
			}
			if err != nil {
				notice := mc.makeMediaFailure(context.Background(), media, nil, err).Content.Body
				if strings.Contains(notice, "\n") {
					t.Errorf("error notice has the file name as a caption: %q", notice)
				}
			}
		})
	}
}

// packTestSticker returns a lottie animation in WhatsApp's zip format.
func packTestSticker(t *testing.T, animation string) ([]byte, error) {
	t.Helper()
	file, err := os.Create(filepath.Join(t.TempDir(), "sticker.was"))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if _, err = file.WriteString(animation); err != nil {
		return nil, err
	} else if _, err = file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	} else if err = PackAnimatedSticker(file); err != nil {
		return nil, err
	}
	return io.ReadAll(file)
}
